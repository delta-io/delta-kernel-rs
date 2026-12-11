use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

#[cfg(feature = "declarative-plans")]
use delta_kernel::committer::write_commit_json_declarative;
use delta_kernel::committer::{
    CommitMetadata, CommitResponse, CommitType, Committer, PublishMetadata, list_published_commits,
    list_published_commits_with_cancellation, merge_published_and_ratified_commits,
};
#[cfg(feature = "declarative-plans")]
use delta_kernel::plans::{PlanExecutor, RelationRef};
use delta_kernel::{
    Engine, FileMeta, FilteredEngineData, KernelError as DeltaError, KernelResult,
    KernelResultIterator, WinningCommits,
};
use tracing::instrument::WithSubscriber;
use tracing::{Instrument, debug, info};
use unity_catalog_delta_client_api::{
    Commit, DeltaTableRequirement, DeltaTableUpdate, Error as ClientError, LoadTableClient,
    TableIdentifier, UpdateTableClient, UpdateTableRequest,
};

use crate::constants::{
    CATALOG_MANAGED_FEATURE, CLUSTERING_DOMAIN_NAME, ENABLE_IN_COMMIT_TIMESTAMPS,
    IN_COMMIT_TIMESTAMP_FEATURE, UC_TABLE_ID_KEY, VACUUM_PROTOCOL_CHECK_FEATURE,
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

    /// Fetches this table's ratified commit paths and latest version from UC.
    ///
    /// Both come from one validated [`LoadTableClient::load_table`] response. This does not list
    /// storage or read commit contents.
    async fn get_commits(
        &self,
        table_root: &url::Url,
    ) -> delta_kernel::Result<(Vec<delta_kernel::LogPath>, delta_kernel::Version)> {
        let loaded_table = self
            .table_client
            .load_table(&self.table.catalog, &self.table.schema, &self.table.table)
            .await
            .map_err(errors::CatalogReadError::from)?;
        require!(
            loaded_table.metadata.table_uuid == self.table_id,
            errors::CatalogReadError::TableIdMismatch.into()
        );
        let latest_table_version = loaded_table
            .latest_table_version
            .ok_or(errors::CatalogReadError::MissingLatestVersion)?;
        let max_catalog_version = u64::try_from(latest_table_version).map_err(|_| {
            delta_kernel::DeltaError::invalid_version(
                latest_table_version,
                Some(Box::new(DeltaError::generic(
                    "catalog reported a negative table version",
                ))),
            )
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
    fn validate_catalog_managed_state(&self, commit_metadata: &CommitMetadata) -> KernelResult<()> {
        require!(
            commit_metadata.commit_type() != CommitType::UpgradeToCatalogManaged,
            errors::upgrade_downgrade_unsupported("upgrade")
        );
        require!(
            commit_metadata.commit_type() != CommitType::DowngradeToPathBased,
            errors::upgrade_downgrade_unsupported("downgrade")
        );
        require!(
            Self::has_catalog_managed_feature(commit_metadata),
            errors::missing_feature(CATALOG_MANAGED_FEATURE)
        );
        // UC mandates vacuumProtocolCheck for its catalog-managed tables.
        require!(
            commit_metadata.has_writer_feature(VACUUM_PROTOCOL_CHECK_FEATURE)
                && commit_metadata.has_reader_feature(VACUUM_PROTOCOL_CHECK_FEATURE),
            errors::missing_feature(VACUUM_PROTOCOL_CHECK_FEATURE)
        );
        require!(
            commit_metadata.has_writer_feature(IN_COMMIT_TIMESTAMP_FEATURE),
            errors::missing_feature(IN_COMMIT_TIMESTAMP_FEATURE)
        );

        let config = commit_metadata
            .metadata_configuration()
            .ok_or_else(errors::missing_metadata_configuration)?;
        let table_id = config
            .get(UC_TABLE_ID_KEY)
            .ok_or_else(|| errors::missing_property(UC_TABLE_ID_KEY))?;
        require!(
            table_id == &self.table_id,
            errors::table_id_mismatch(&self.table_id, table_id)
        );
        require!(
            config.get(ENABLE_IN_COMMIT_TIMESTAMPS).map(String::as_str) == Some("true"),
            errors::ict_not_enabled()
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
    ) -> KernelResult<CommitResponse> {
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
            Err(e) => Err(e),
        }
    }

    /// Commit version >= 1. Validates catalog-managed status hasn't changed, writes a staged
    /// commit file, and calls the UC commit API to ratify it.
    fn commit_version_non_zero(
        &self,
        commit_metadata: CommitMetadata,
        write: impl FnOnce(&url::Url) -> KernelResult<FileMeta>,
    ) -> KernelResult<CommitResponse>
    where
        C: 'static,
    {
        debug_assert!(
            commit_metadata.version() != 0,
            "commit_version_non_zero called with version 0"
        );
        self.validate_catalog_managed_state(&commit_metadata)?;
        Self::validate_no_alter_table_changes(&commit_metadata)?;
        let staged_commit_path = commit_metadata.staged_commit_path()?;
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
            Err(ClientError::CommitVersionAlreadyExists { version })
                if u64::try_from(version).ok() == Some(commit_metadata.version()) =>
            {
                Ok(CommitResponse::Conflict {
                    version: commit_metadata.version(),
                })
            }
            Err(e) => Err(DeltaError::Generic(format!("UC update_table error: {e}"))),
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
    ) -> KernelResult<CommitResponse> {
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
        executor: &dyn PlanExecutor,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        if commit_metadata.version() == 0 {
            return self.commit_version_0(&commit_metadata, |path| {
                write_commit_json_declarative(executor, actions, path.clone())
            });
        }
        self.commit_version_non_zero(commit_metadata, |path| {
            write_commit_json_declarative(executor, actions, path.clone())
        })
    }

    /// Loads winning history from published files and catalog-ratified staged commits.
    /// Requires [`LoadTableClient::load_table`] support; otherwise returns Unsupported. The load
    /// response must include a nonnegative `latest_table_version`, even when its commit list is
    /// empty. Call this method from within a multi-threaded Tokio runtime.
    ///
    /// Starts LIST alongside the catalog read. Requests LIST cancellation when validated catalog
    /// history covers the requested range or the catalog fails, and joins both operations before
    /// returning. Storage handlers decide whether pending I/O can be interrupted. If backfill
    /// leaves a gap, performs one recovery LIST from the first missing version.
    ///
    /// Discovery for a version 0 conflict is unsupported because it would load another table's
    /// history after a failed create.
    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &url::Url,
        conflict_version: delta_kernel::Version,
    ) -> delta_kernel::Result<WinningCommits> {
        require!(
            conflict_version != 0,
            DeltaError::unsupported("A create-table conflict cannot be rebased onto another table")
                .into()
        );
        let storage = engine.storage_handler();
        with_tokio_blocking_context(|handle| {
            let committer = Self::new(
                Arc::clone(&self.table_client),
                self.table_id.clone(),
                self.table.clone(),
            );
            let catalog_root = table_root.clone();
            let cancellation = Arc::new(ListCancellation(tokio::sync::watch::channel(false).0));
            let mut cancel_on_exit = CancelListOnDrop(Some(cancellation.clone()));
            // Start the UC fetch on a Tokio worker so it overlaps LIST 1 below.
            let catalog = handle.spawn(
                async move {
                    let (tail, latest) = committer.get_commits(&catalog_root).await?;
                    if let Err(error) = merge_published_and_ratified_commits(
                        &catalog_root,
                        conflict_version,
                        &[],
                        &tail,
                        latest,
                    ) {
                        errors::first_missing_version(error, conflict_version)?;
                        cancel_on_exit.0 = None;
                    }
                    drop(cancel_on_exit);
                    Ok::<_, delta_kernel::Error>((tail, latest))
                }
                .in_current_span()
                .with_current_subscriber(),
            );
            // LIST 1: observe published commits before the catalog bound is known.
            let published = catch_committer_panic("LIST panicked", || {
                list_published_commits_with_cancellation(
                    storage.as_ref(),
                    table_root,
                    conflict_version,
                    None,
                    Some(cancellation),
                )
            })
            .map_err(delta_kernel::Error::from)
            .and_then(|files| files);
            // Join the UC fetch even if LIST 1 failed, so no catalog task outlives this call.
            let (tail, latest) = handle.block_on(catalog).map_err(|error| {
                DeltaError::join_failure(format!("Catalog commit-history task failed: {error}"))
            })??;
            let first_missing = match merge_published_and_ratified_commits(
                table_root,
                conflict_version,
                published.as_deref().unwrap_or(&[]),
                &tail,
                latest,
            ) {
                Ok(history) => return Ok(history),
                Err(error) => errors::first_missing_version(error, conflict_version)?,
            };
            let mut published = published?;
            // LIST 2: recover only the missing published suffix, pinned to the same UC bound.
            let recovered = catch_committer_panic("LIST panicked", || {
                list_published_commits(storage.as_ref(), table_root, first_missing, Some(latest))
            })??;
            published.retain(|entry| entry.version() < first_missing);
            published.extend(recovered);
            merge_published_and_ratified_commits(
                table_root,
                conflict_version,
                &published,
                &tail,
                latest,
            )
        })?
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

struct ListCancellation(tokio::sync::watch::Sender<bool>);

impl delta_kernel::CancellationToken for ListCancellation {
    fn is_cancelled(&self) -> bool {
        *self.0.borrow()
    }

    fn cancelled_future(&self) -> delta_kernel::CancelledFuture<'_> {
        Box::pin(async move {
            let _ = self.0.subscribe().wait_for(|cancelled| *cancelled).await;
        })
    }
}

struct CancelListOnDrop(Option<Arc<ListCancellation>>);

impl Drop for CancelListOnDrop {
    fn drop(&mut self) {
        if let Some(cancellation) = &self.0 {
            cancellation.0.send_replace(true);
        }
    }
}

fn with_tokio_blocking_context<T>(
    operation: impl FnOnce(&tokio::runtime::Handle) -> T,
) -> KernelResult<T> {
    let handle = tokio::runtime::Handle::try_current()
        .map_err(|_| DeltaError::generic("UCCommitter may only be used within a tokio runtime"))?;
    // The FFI runtime can appear single-threaded even when block_in_place is supported, so
    // runtime_flavor cannot reliably replace catching this runtime precondition failure.
    catch_committer_panic(
        "UCCommitter operation panicked (requires a multi-threaded tokio runtime)",
        || tokio::task::block_in_place(|| operation(&handle)),
    )
}

fn catch_committer_panic<T>(context: &str, request: impl FnOnce() -> T) -> KernelResult<T> {
    catch_unwind(AssertUnwindSafe(request)).map_err(|panic| {
        let msg = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string());
        DeltaError::generic(format!("{context}: {msg}"))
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
    use std::collections::HashMap;
    use std::error::Error as _;
    use std::fs;
    use std::future::Future;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::{self, RecvTimeoutError};
    use std::time::Duration;

    use bytes::Bytes;
    use delta_kernel::arrow::array::{Array, RecordBatch, StringArray};
    use delta_kernel::committer::{CatalogCommit, CommitMetadata};
    use delta_kernel::engine::arrow_data::ArrowEngineData;
    use delta_kernel::engine::sync::SyncEngine;
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::engine::sync::plan::SyncPlanExecutor;
    use delta_kernel::engine::{CountingEngine, DelegatingEngine};
    use delta_kernel::object_store::local::LocalFileSystem;
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::plans::{PlanBuilder, PlanExecutor};
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::schema::schema_ref;
    use delta_kernel::{EngineData, FileSlice, FilteredEngineData, StorageHandler, Version};
    use delta_kernel_default_engine::DefaultEngine;
    use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
    use rstest::rstest;
    use test_utils::{LoggingTest, ensure_metrics_compatible_global_subscriber};
    use unity_catalog_delta_client_api::error::Result;
    use unity_catalog_delta_client_api::{InMemoryUpdateTableClient, LoadTableResponse, TableData};
    use url::Url;

    use super::*;

    #[derive(Default)]
    enum MockResponse {
        #[default]
        Success,
        VersionConflict(i64),
        Unknown,
    }

    #[derive(Default)]
    struct MockCatalogClient {
        requests: Mutex<Vec<UpdateTableRequest>>,
        response: MockResponse,
        panic_on_construction: bool,
        history: Mutex<MockHistory>,
        history_calls: AtomicUsize,
    }

    #[derive(Default)]
    struct MockHistory {
        response: Option<LoadTableResponse>,
        error: Option<ClientError>,
        panics: bool,
        completion: Option<mpsc::Sender<()>>,
        list_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
        result_gate: Option<(mpsc::Sender<()>, tokio::sync::oneshot::Receiver<()>)>,
    }

    impl LoadTableClient for MockCatalogClient {
        fn load_table(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> impl Future<Output = Result<LoadTableResponse>> {
            assert!(
                !self.panic_on_construction,
                "Catalog future construction panicked"
            );
            async {
                self.history_calls.fetch_add(1, Ordering::SeqCst);
                let (_completion, list_gate, result_gate) = {
                    let mut history = self.history.lock().unwrap();
                    (
                        history.completion.take(),
                        history.list_gate.take(),
                        history.result_gate.take(),
                    )
                };
                tokio::task::yield_now().await;
                info!("Mock catalog history read");
                if let Some((started, release)) = list_gate {
                    tokio::time::timeout(Duration::from_secs(5), started.notified())
                        .await
                        .unwrap();
                    release.notify_one();
                }
                if let Some((started, release)) = result_gate {
                    started.send(()).unwrap();
                    tokio::time::timeout(Duration::from_secs(5), release)
                        .await
                        .unwrap()
                        .unwrap();
                }
                let mut history = self.history.lock().unwrap();
                assert!(!history.panics, "Catalog polling panicked");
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
        ) -> impl Future<Output = Result<()>> {
            assert!(
                !self.panic_on_construction,
                "Catalog future construction panicked"
            );
            async move {
                self.requests.lock().unwrap().push(request);
                match &self.response {
                    MockResponse::Success => Ok(()),
                    MockResponse::VersionConflict(version) => {
                        Err(ClientError::CommitVersionAlreadyExists { version: *version })
                    }
                    MockResponse::Unknown => {
                        Err(ClientError::Generic("Unknown acceptance".to_string()))
                    }
                }
            }
        }
    }

    #[derive(Default)]
    struct DiscoveryStorage {
        listings: Mutex<std::vec::IntoIter<Vec<KernelResult<FileMeta>>>>,
        requests: Mutex<Vec<(Url, Option<Url>)>>,
        gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
        cooperative_cancellation: bool,
        panic_on_list: Option<usize>,
        completed: Arc<AtomicUsize>,
        iterator_completion: Mutex<Option<mpsc::Sender<()>>>,
    }

    impl StorageHandler for DiscoveryStorage {
        fn list_from(
            &self,
            path: &Url,
            end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            self.list_from_with_cancellation(path, end, None)
        }

        fn list_from_with_cancellation(
            &self,
            path: &Url,
            end: Option<&Url>,
            cancellation_token: Option<delta_kernel::CancellationTokenRef>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            if cancellation_token
                .as_ref()
                .is_some_and(|token| token.is_cancelled())
            {
                return Err(DeltaError::Cancelled);
            }
            let list_number = {
                let mut requests = self.requests.lock().unwrap();
                requests.push((path.clone(), end.cloned()));
                requests.len()
            };
            let mut files = self
                .listings
                .lock()
                .unwrap()
                .next()
                .expect("Unexpected extra LIST")
                .into_iter();
            let mut gate = self.gate.lock().unwrap().take();
            let panic_on_list = self.panic_on_list;
            let completed = self.completed.clone();
            let completion = self.iterator_completion.lock().unwrap().take();
            let cooperative_cancellation = self.cooperative_cancellation;
            Ok(Box::new(std::iter::from_fn(move || {
                let _completion = &completion;
                if cancellation_token
                    .as_ref()
                    .is_some_and(|token| token.is_cancelled())
                {
                    return Some(Err(DeltaError::Cancelled));
                }
                if let Some((started, release)) = gate.take() {
                    started.notify_one();
                    tokio::runtime::Handle::current().block_on(async {
                        let released =
                            tokio::time::timeout(Duration::from_secs(5), release.notified());
                        if let Some(token) = cancellation_token
                            .as_ref()
                            .filter(|_| cooperative_cancellation)
                        {
                            tokio::select! {
                                result = released => result.unwrap(),
                                _ = token.cancelled_future() => {},
                            }
                        } else {
                            released.await.unwrap();
                        }
                    });
                    if cooperative_cancellation
                        && cancellation_token
                            .as_ref()
                            .is_some_and(|token| token.is_cancelled())
                    {
                        return Some(Err(DeltaError::Cancelled));
                    }
                }
                assert_ne!(panic_on_list, Some(list_number), "LIST iterator panicked");
                let file = files.next();
                if file.is_none() {
                    completed.fetch_add(1, Ordering::SeqCst);
                }
                file
            })))
        }

        fn read_files(
            &self,
            _: Vec<FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
            panic!("Unexpected read")
        }
        fn copy_atomic(&self, _: &Url, _: &Url) -> KernelResult<()> {
            panic!("Unexpected copy")
        }
        fn put(&self, _: &Url, _: Bytes, _: bool) -> KernelResult<()> {
            panic!("Unexpected write")
        }
        fn head(&self, _: &Url) -> KernelResult<FileMeta> {
            panic!("Unexpected HEAD")
        }
        fn delete(&self, _: &Url) -> KernelResult<()> {
            panic!("Unexpected delete")
        }
    }

    #[rstest]
    fn discovery_preserves_scoped_catalog_logging(#[values(false, true)] with_span: bool) {
        // GIVEN: only the caller has a scoped logging subscriber, with or without a parent span.
        ensure_metrics_compatible_global_subscriber();
        let logs = LoggingTest::new();
        let caller_span = with_span.then(|| tracing::info_span!("winning_commits_discovery"));
        let _span = caller_span.as_ref().map(tracing::Span::enter);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let _runtime = runtime.enter();
        let root = Url::parse("memory:///table/").unwrap();
        let engine = SyncEngine::in_memory();
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            "test-table-id",
            Some(1),
            vec![staged_commit(1)],
        ));

        // WHEN: the catalog future yields and resumes on a Tokio worker during discovery.
        let winning = committer.get_winning_commits(&engine, &root, 1).unwrap();

        // THEN: catalog events reach the caller's subscriber and retain its parent span.
        assert_eq!(winning.end_version(), 1);
        let captured = logs.logs();
        assert!(captured.contains("Mock catalog history read"), "{captured}");
        assert_eq!(captured.contains("winning_commits_discovery"), with_span);
    }

    #[rstest]
    #[case::complete(&[1, 2, 3], &[], &[3], 3, false, None)]
    #[case::middle_gap(&[1, 3], &[2, 3, 4], &[4], 4, false, None)]
    #[case::empty_tail(&[1], &[2, 3], &[], 3, false, None)]
    #[case::empty_listing(&[], &[1, 2, 3], &[], 3, false, None)]
    #[case::missing_start(&[3], &[1, 2, 3], &[], 3, false, None)]
    #[case::still_missing(&[1], &[3], &[], 3, false, Some("Table version 2 is missing"))]
    #[case::invalid_catalog(&[1], &[], &[2], 3, false, Some("does not match max catalog version"))]
    #[case::unused_list_failure(&[], &[], &[1, 2, 3], 3, true, None)]
    #[case::required_list_failure(&[], &[], &[3], 3, true, Some("LIST failed"))]
    #[case::invalid_catalog_list_failure(&[], &[], &[2], 3, true, Some("does not match max catalog version"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn discovery_overlaps_list_and_retries_only_missing_published_history(
        #[case] initial: &[Version],
        #[case] recovered: &[Version],
        #[case] catalog: &[Version],
        #[case] latest: Version,
        #[case] list_error: bool,
        #[case] expected_error: Option<&str>,
    ) {
        // GIVEN: LIST iteration waits for the catalog future, which waits for LIST to be pulled.
        let root = Url::parse("memory:///table/").unwrap();
        let files = |versions: &[Version]| -> Vec<KernelResult<FileMeta>> {
            versions
                .iter()
                .map(|version| Ok(FileMeta::new(published_commit_url(&root, *version), 0, 1)))
                .collect()
        };
        let release = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let storage = Arc::new(DiscoveryStorage {
            listings: Mutex::new(
                vec![
                    if list_error {
                        vec![Err(DeltaError::generic("LIST failed"))]
                    } else {
                        files(initial)
                    },
                    files(recovered),
                ]
                .into_iter(),
            ),
            gate: Mutex::new(Some((started.clone(), release.clone()))),
            ..Default::default()
        });
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::in_memory()))
            .with_storage_handler(storage.clone());
        let committer = test_committer();
        *committer.table_client.history.lock().unwrap() = MockHistory {
            list_gate: Some((started, release)),
            response: Some(catalog_table_response(
                "test-table-id",
                Some(latest as i64),
                catalog.iter().copied().map(staged_commit).collect(),
            )),
            ..Default::default()
        };

        // WHEN: discovery overlaps both reads on a one-worker runtime.
        let result = committer.get_winning_commits(&engine, &root, 1);

        // THEN: one catalog response pins the bound; only gaps trigger a recovery LIST.
        if let Some(message) = expected_error {
            test_utils::assert_result_error_with_message(result, message);
        } else {
            let winners = result.unwrap();
            assert_eq!(winners.end_version(), latest);
            assert_eq!(winners.commits().len() as u64, latest);
            for entry in winners.commits() {
                assert_eq!(
                    entry.file_meta().last_modified,
                    if catalog.contains(&entry.version()) {
                        42
                    } else {
                        0
                    }
                );
            }
        }
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            1
        );
        let requests = storage.requests.lock().unwrap();
        let needs_recovery = !recovered.is_empty();
        assert_eq!(requests.len(), if needs_recovery { 2 } else { 1 });
        if needs_recovery {
            let first_missing = (1..=latest)
                .find(|version| !initial.contains(version))
                .unwrap();
            assert_eq!(
                requests[1].0,
                root.join(&format!("_delta_log/{first_missing:020}"))
                    .unwrap()
            );
            assert_eq!(
                requests[1].1,
                Some(
                    root.join(&format!("_delta_log/{:020}", latest + 1))
                        .unwrap()
                )
            );
        }
    }

    #[rstest]
    #[case::recovery_io_error(2, false, false)]
    #[case::recovery_panic(2, true, false)]
    #[case::required_initial_panic(1, true, false)]
    #[case::unused_initial_panic(1, true, true)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn discovery_list_failures_do_not_start_another_list(
        #[case] failed_list: usize,
        #[case] panics: bool,
        #[case] catalog_covers_range: bool,
    ) {
        // GIVEN: LIST fails initially or while recovering version 2 under the same catalog bound.
        let root = Url::parse("memory:///table/").unwrap();
        let storage = Arc::new(DiscoveryStorage {
            listings: Mutex::new(
                vec![
                    vec![Ok(FileMeta::new(published_commit_url(&root, 1), 0, 1))],
                    vec![Err(DeltaError::generic("Recovery LIST failed"))],
                ]
                .into_iter(),
            ),
            panic_on_list: panics.then_some(failed_list),
            ..Default::default()
        });
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::in_memory()))
            .with_storage_handler(storage.clone());
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            "test-table-id",
            Some(3),
            (if catalog_covers_range { 1..=3 } else { 3..=3 })
                .map(staged_commit)
                .collect(),
        ));

        // WHEN: discovery consumes the failing iterator.
        let result = committer.get_winning_commits(&engine, &root, 1);

        // THEN: an unused panic is ignored; required failures return without another LIST.
        if catalog_covers_range {
            let winners = result.unwrap();
            assert_eq!(winners.end_version(), 3);
            assert_eq!(
                winners
                    .commits()
                    .iter()
                    .map(|entry| entry.version())
                    .collect::<Vec<_>>(),
                vec![1, 2, 3],
            );
        } else {
            assert!(matches!(
                &result,
                Err(delta_kernel::Error::Kernel(error))
                    if matches!(error.without_backtrace(), DeltaError::Generic(_))
            ));
            assert!(!result.as_ref().unwrap_err().to_string().contains("runtime"));
            test_utils::assert_result_error_with_message(
                result,
                if panics {
                    "LIST panicked"
                } else {
                    "Recovery LIST failed"
                },
            );
        }
        assert_eq!(storage.requests.lock().unwrap().len(), failed_list);
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            1
        );
    }

    #[rstest]
    #[case::catalog_error(false, false)]
    #[case::catalog_panic(true, false)]
    #[case::catalog_covers_range(false, true)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn catalog_completion_cancels_unneeded_list(
        #[case] panics: bool,
        #[case] covers_range: bool,
        #[values(false, true)] cooperative_cancellation: bool,
    ) {
        // GIVEN: UC supplies all winning commits or fails while LIST is blocked in next().
        let root = Url::parse("memory:///table/").unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let storage = Arc::new(DiscoveryStorage {
            listings: Mutex::new(vec![vec![]].into_iter()),
            gate: Mutex::new(Some((started.clone(), release.clone()))),
            cooperative_cancellation,
            ..Default::default()
        });
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::in_memory()))
            .with_storage_handler(storage.clone());
        let committer = test_committer();
        let (catalog_completion, completion) = mpsc::channel();
        *committer.table_client.history.lock().unwrap() = MockHistory {
            list_gate: Some((started, Arc::new(tokio::sync::Notify::new()))),
            completion: Some(catalog_completion),
            response: covers_range
                .then(|| catalog_table_response("test-table-id", Some(1), vec![staged_commit(1)])),
            error: (!covers_range).then(|| ClientError::Generic("Catalog history failed".into())),
            panics,
            ..Default::default()
        };
        let (finished, returned) = mpsc::channel();
        let controller = std::thread::spawn(move || {
            let catalog_finished = completion.recv_timeout(Duration::from_secs(5));
            if cooperative_cancellation {
                let _ = returned.recv_timeout(Duration::from_secs(5));
            }
            release.notify_one();
            catalog_finished
        });

        // WHEN: discovery returns before a cooperative LIST is released by the controller.
        let result = committer.get_winning_commits(&engine, &root, 1);
        let completed_at_return = storage.completed.load(Ordering::SeqCst);
        let _ = finished.send(());
        let catalog_finished = controller.join().unwrap();

        // THEN: cooperative storage is cancelled; noncooperative storage must finish its pull.
        assert!(matches!(
            catalog_finished,
            Err(RecvTimeoutError::Disconnected)
        ));
        assert_eq!(completed_at_return, usize::from(!cooperative_cancellation));
        assert_eq!(storage.requests.lock().unwrap().len(), 1);
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            1
        );
        if covers_range {
            let winners = result.unwrap();
            assert_eq!(winners.start_version(), 1);
            assert_eq!(winners.end_version(), 1);
            assert_eq!(winners.commits()[0].file_meta().last_modified, 42);
            return;
        }
        assert!(matches!(
            &result,
            Err(delta_kernel::Error::Kernel(error)) if matches!(
                (error.without_backtrace(), panics),
                (DeltaError::JoinFailure(_), true) | (DeltaError::CatalogReadError { .. }, false)
            )
        ));
        test_utils::assert_result_error_with_message(
            result,
            if panics {
                "Catalog polling panicked"
            } else {
                "Catalog history failed"
            },
        );
    }

    #[rstest]
    #[case::list_error(false, false)]
    #[case::list_panic(true, false)]
    #[case::both_errors(false, true)]
    fn list_failure_waits_for_catalog_and_preserves_catalog_error_precedence(
        #[case] list_panics: bool,
        #[case] catalog_fails: bool,
    ) {
        // GIVEN: LIST fails before the independently gated catalog is allowed to complete.
        let root = Url::parse("memory:///table/").unwrap();
        let (list_completion, list_finished) = mpsc::channel();
        let storage = Arc::new(DiscoveryStorage {
            listings: Mutex::new(
                vec![vec![Err(DeltaError::generic("LIST history failed"))]].into_iter(),
            ),
            panic_on_list: list_panics.then_some(1),
            iterator_completion: Mutex::new(Some(list_completion)),
            ..Default::default()
        });
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::in_memory()))
            .with_storage_handler(storage.clone());
        let committer = test_committer();
        let client = committer.table_client.clone();
        let (catalog_started, ready) = mpsc::channel();
        let (release, wait) = tokio::sync::oneshot::channel();
        let (catalog_completion, catalog_finished) = mpsc::channel();
        *client.history.lock().unwrap() = MockHistory {
            result_gate: Some((catalog_started, wait)),
            completion: Some(catalog_completion),
            response: Some(catalog_table_response("test-table-id", Some(1), vec![])),
            error: catalog_fails.then(|| ClientError::Generic("Catalog history failed".into())),
            ..Default::default()
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (send, receive) = mpsc::channel();

        // WHEN: LIST finishes while the catalog response remains pending.
        let _task = runtime.spawn_blocking(move || {
            let _ = send.send(committer.get_winning_commits(&engine, &root, 1));
        });
        let catalog_started = ready.recv_timeout(Duration::from_secs(5));
        let list_finished = list_finished.recv_timeout(Duration::from_secs(5));
        let early_result = receive.recv_timeout(Duration::from_millis(100));
        let waited_for_catalog = matches!(&early_result, Err(RecvTimeoutError::Timeout));
        let _ = release.send(());
        let result = match early_result {
            Ok(result) => Ok(result),
            Err(_) => receive.recv_timeout(Duration::from_secs(5)),
        };
        let catalog_finished = catalog_finished.recv_timeout(Duration::from_secs(5));
        runtime.shutdown_background();

        // THEN: discovery joins the catalog, whose error takes precedence when both reads fail.
        assert!(catalog_started.is_ok());
        assert!(matches!(list_finished, Err(RecvTimeoutError::Disconnected)));
        assert!(waited_for_catalog);
        assert!(matches!(
            catalog_finished,
            Err(RecvTimeoutError::Disconnected)
        ));
        test_utils::assert_result_error_with_message(
            result.expect("discovery stalled after releasing the catalog"),
            if catalog_fails {
                "Catalog history failed"
            } else if list_panics {
                "LIST iterator panicked"
            } else {
                "LIST history failed"
            },
        );
        assert_eq!(storage.requests.lock().unwrap().len(), 1);
        assert_eq!(client.history_calls.load(Ordering::SeqCst), 1);
        assert!(client.requests.lock().unwrap().is_empty());
    }

    #[test]
    fn discovery_in_blocking_pool_does_not_wait_for_another_blocking_slot() {
        // GIVEN: discovery's caller occupies the runtime's only blocking slot.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let root = Url::parse("memory:///table/").unwrap();
        let storage = Arc::new(DiscoveryStorage {
            listings: Mutex::new(vec![vec![]].into_iter()),
            ..Default::default()
        });
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::in_memory()))
            .with_storage_handler(storage.clone());
        let committer = test_committer();
        let client = committer.table_client.clone();
        let (send, receive) = mpsc::channel();

        // WHEN: an unsupported catalog is queried from a blocking-pool caller.
        let _task = runtime.spawn_blocking(move || {
            let _ = send.send(committer.get_winning_commits(&engine, &root, 1));
        });
        let result = receive.recv_timeout(Duration::from_secs(5));
        runtime.shutdown_background();

        // THEN: shutdown cannot hang even on failure, and discovery returns the catalog error.
        assert!(matches!(
            result.expect("discovery stalled in the single-slot blocking pool"),
            Err(delta_kernel::Error::Kernel(error))
                if matches!(error.without_backtrace(), DeltaError::Unsupported(_))
        ));
        assert_eq!(storage.requests.lock().unwrap().len(), 1);
        assert_eq!(client.history_calls.load(Ordering::SeqCst), 1);
    }

    #[rstest]
    fn discovery_with_local_storage_completes(
        #[values(false, true)] shared_runtime: bool,
        #[values(false, true)] blocking_caller: bool,
    ) {
        // GIVEN: real filesystem I/O uses a shared runtime or DefaultEngine's background runtime.
        let tmp_dir = tempfile::tempdir().unwrap();
        let root = Url::from_directory_path(tmp_dir.path()).unwrap();
        fs::create_dir(tmp_dir.path().join("_delta_log")).unwrap();
        fs::write(
            published_commit_url(&root, 1).to_file_path().unwrap(),
            "published",
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(if shared_runtime { 4 } else { 1 })
            .enable_all()
            .build()
            .unwrap();
        let builder = DefaultEngine::builder(Arc::new(LocalFileSystem::new()));
        let engine: Arc<dyn Engine> = if shared_runtime {
            let executor = Arc::new(TokioMultiThreadExecutor::new(runtime.handle().clone()));
            Arc::new(builder.with_task_executor(executor).build())
        } else {
            Arc::new(builder.build())
        };
        let committer = test_committer();
        let client = committer.table_client.clone();
        client.history.lock().unwrap().response =
            Some(catalog_table_response("test-table-id", Some(1), vec![]));
        let (send, receive) = mpsc::channel();

        // WHEN: an async worker or blocking-pool caller invokes synchronous discovery.
        let discovery = move || {
            let _ = send.send(committer.get_winning_commits(engine.as_ref(), &root, 1));
        };
        let _task = if blocking_caller {
            runtime.spawn_blocking(discovery)
        } else {
            runtime.spawn(async move { discovery() })
        };
        let result = receive.recv_timeout(Duration::from_secs(5));
        runtime.shutdown_background();

        // THEN: both supported executors return the published winner without stalling discovery.
        let winners = result
            .expect("discovery stalled with DefaultEngine storage")
            .unwrap();
        assert_eq!(winners.start_version(), 1);
        assert_eq!(winners.end_version(), 1);
        assert_eq!(winners.commits().len(), 1);
        assert_eq!(winners.commits()[0].version(), 1);
        assert_eq!(client.history_calls.load(Ordering::SeqCst), 1);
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
        Commit::new(
            version as i64,
            0,
            format!("{version:020}.00000000-0000-4000-8000-{version:012}.json"),
            1,
            42,
        )
    }

    fn test_committer() -> UCCommitter<MockCatalogClient> {
        test_committer_with_response(MockResponse::Success)
    }

    fn test_committer_with_response(response: MockResponse) -> UCCommitter<MockCatalogClient> {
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
    ) -> delta_kernel::KernelResult<CommitResponse> {
        commit_with_values(committer, engine, style, commit_metadata, &["value"])
    }

    fn commit_with_values<C: UpdateTableClient + LoadTableClient + 'static>(
        committer: &UCCommitter<C>,
        engine: &dyn Engine,
        style: CommitStyle,
        commit_metadata: CommitMetadata,
        values: &[&str],
    ) -> delta_kernel::KernelResult<CommitResponse> {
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
                committer.commit_declarative(
                    &executor,
                    Box::new(actions.into_iter()),
                    commit_metadata,
                )
            }
        }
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
            Some(version) => MockResponse::VersionConflict(version),
            None => MockResponse::Unknown,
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
    async fn catalog_conflict_discovers_published_and_staged_winners(#[case] style: CommitStyle) {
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
            catalog_managed_commit_metadata(table_root.clone(), 1),
        )
        .unwrap();
        // THEN: the catalog confirms a conflicting proposal at version 1.
        assert!(matches!(result, CommitResponse::Conflict { version: 1 }));

        // WHEN: a prefix is published and those descriptors leave the catalog tail.
        let commits = ratified_paths
            .iter()
            .take(2)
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
        committer
            .publish(&engine, PublishMetadata::try_new(2, commits).unwrap())
            .unwrap();
        client.insert_table(
            "test-table-id",
            TableData {
                max_ratified_version: 3,
                catalog_commits: client
                    .load_table_response("test-table-id", "memory:///")
                    .unwrap()
                    .commits
                    .into_iter()
                    .filter(|commit| commit.version > 2)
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
        let winners = committer
            .get_winning_commits(&engine, &table_root, 1)
            .unwrap();
        // THEN: discovery returns only ratified commits through the observed catalog bound.
        assert_eq!(winners.start_version(), 1);
        assert_eq!(winners.end_version(), 3);
        assert_eq!(
            winners
                .commits()
                .iter()
                .map(|winner| winner.version())
                .collect::<Vec<_>>(),
            vec![1, 2, 3],
        );
        for (winner, ratified) in winners.commits().iter().zip(ratified_paths) {
            let expected_path = if winner.version() <= 2 {
                published_commit_url(&table_root, winner.version())
            } else {
                ratified.location
            };
            assert_eq!(
                winner.file_meta(),
                &engine.storage_handler().head(&expected_path).unwrap(),
            );
        }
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
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            actual_table_uuid,
            latest_version,
            vec![],
        ));
        let table_root = url::Url::parse("file:///table/").unwrap();
        let engine = CountingEngine::new_only_storage_io(Arc::new(SyncEngine::in_memory()));
        let result = committer.get_winning_commits(&engine, &table_root, 1);
        if latest_version.is_some_and(|version| version < 0) {
            assert!(matches!(result, Err(delta_kernel::Error::Delta(_))));
        } else {
            assert!(matches!(
                &result,
                Err(delta_kernel::Error::Kernel(error))
                    if matches!(error.without_backtrace(), DeltaError::CatalogReadError { .. })
            ));
        }
        test_utils::assert_result_error_with_message(result, expected_message);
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
            .map_err(delta_kernel::Error::from)
        };

        // THEN: construction stays inside the same panic boundary as polling the future.
        if read_history {
            assert!(matches!(
                &result,
                Err(delta_kernel::Error::Kernel(error))
                    if matches!(error.without_backtrace(), DeltaError::JoinFailure(_))
            ));
        }
        test_utils::assert_result_error_with_message(
            result,
            "Catalog future construction panicked",
        );
    }

    #[test]
    fn create_conflict_does_not_fetch_another_tables_history() {
        let committer = test_committer();
        let root = url::Url::parse("file:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
        assert!(matches!(
            committer.get_winning_commits(&engine, &root, 0),
            Err(delta_kernel::Error::Kernel(error))
                if matches!(error.without_backtrace(), DeltaError::Unsupported(_))
        ));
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
            ..Default::default()
        };
        let engine = SyncEngine::in_memory();

        // WHEN: the caller retries fetching, then explicitly refreshes the history again.
        let result = committer.get_winning_commits(&engine, &root, 1);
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
                if matches!(inner.without_backtrace(), DeltaError::CatalogReadError { .. })
        ));
        test_utils::assert_result_error_with_message(result, "UC commit-history read failed");
        let first = committer.get_winning_commits(&engine, &root, 1).unwrap();

        // GIVEN: the catalog advances after the first successful fetch.
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            "test-table-id",
            Some(2),
            vec![staged_commit(1), staged_commit(2)],
        ));

        // WHEN: the caller explicitly refreshes its winning history.
        let refreshed = committer.get_winning_commits(&engine, &root, 1).unwrap();

        // THEN: each fetch reaches the catalog and none submits transaction actions.
        assert_eq!(first.end_version(), 1);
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
        let engine = CountingEngine::new_only_storage_io(Arc::new(SyncEngine::in_memory()));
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
    fn commit_version_0_rejects_missing_ict_enablement(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        // Has features and tableId but missing delta.enableInCommitTimestamps=true
        let commit_metadata = CommitMetadata::new_unchecked_with(
            table_root,
            0,
            vec!["catalogManaged", "vacuumProtocolCheck"],
            vec!["catalogManaged", "inCommitTimestamp", "vacuumProtocolCheck"],
            HashMap::from([(
                "io.unitycatalog.tableId".to_string(),
                "test-table-id".to_string(),
            )]),
        )
        .unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        fs::create_dir_all(tmp_dir.path().join("_delta_log")).unwrap();

        let err = commit_with_style(&committer, &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("enableInCommitTimestamps"),
            "expected ICT enablement error, got: {err}"
        );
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
