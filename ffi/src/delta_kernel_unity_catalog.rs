//! FFI hooks that enable constructing a UpdateTableClient.

use std::sync::Arc;

use delta_kernel::committer::Committer;
use delta_kernel::{KernelResult, KernelResultIterator};
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel_default_engine::executor::tokio::{
    TokioBackgroundExecutor, TokioMultiThreadExecutor,
};
use delta_kernel_ffi::handle::Handle;
use delta_kernel_ffi::{KernelStringSlice, OptionalValue, TryFromStringSlice, kernel_string_slice};
use delta_kernel_ffi_macros::handle_descriptor;
use delta_kernel_unity_catalog::UCCommitter;
use tracing::trace;
use unity_catalog_delta_client_api::{
    LoadTableClient, LoadTableResponse, Result as ApiResult, TableIdentifier, UpdateTableClient,
    UpdateTableRequest as ClientUpdateTableRequest,
};

use crate::error::{ErrorAllocators, ExternResult, IntoExternResult as _};
use crate::panic::catch_panic;
use crate::transaction::MutableCommitter;
use crate::{ExclusiveRustString, NullableCvoid};

/// Data representing a commit.
#[repr(C)]
pub struct Commit {
    pub version: i64,
    pub timestamp: i64,
    pub file_name: KernelStringSlice,
    pub file_size: i64,
    pub file_modification_timestamp: i64,
}

/// Request to commit a new version to the table. It must include either a `commit_info` or
/// `latest_backfilled_version`.
#[repr(C)]
pub struct CommitRequest {
    pub table_id: KernelStringSlice,
    pub commit_info: OptionalValue<Commit>,
    pub latest_backfilled_version: OptionalValue<i64>,
    /// json serialized version of the metadata
    pub metadata: OptionalValue<KernelStringSlice>,
    /// json serialized version of the protocol
    pub protocol: OptionalValue<KernelStringSlice>,
}

/// The callback that will be called when the client wants to commit. Return `None` on success, or
/// `Some(error)` if an error occurred.
// Note, it doesn't make sense to return an ExternResult here because that can't hold the string
// error msg
pub type CCommit = extern "C" fn(
    context: NullableCvoid,
    request: CommitRequest,
) -> OptionalValue<Handle<ExclusiveRustString>>;

pub struct FfiUCCommitClient {
    context: NullableCvoid,
    commit_callback: CCommit,
}

// NullableCvoid is NOT `Send` by itself. Here we declare our struct to be Send as it's up to the
// caller to ensure they pass a thread safe pointer that remains valid
unsafe impl Send for FfiUCCommitClient {}
unsafe impl Sync for FfiUCCommitClient {}

impl LoadTableClient for FfiUCCommitClient {
    async fn load_table(&self, _: &str, _: &str, _: &str) -> ApiResult<LoadTableResponse> {
        Err(unity_catalog_delta_client_api::Error::UnsupportedOperation(
            "The C callback does not support table loading".into(),
        ))
    }
}

impl UpdateTableClient for FfiUCCommitClient {
    /// Commit a new version to the table.
    ///
    /// `target` is unused: the FFI CommitRequest is addressed by table UUID (from the request's
    /// AssertTableUuid requirement), not the three-part identifier.
    async fn update_table(
        &self,
        _target: &TableIdentifier,
        request: ClientUpdateTableRequest,
    ) -> ApiResult<()> {
        let table_id = request
            .table_uuid()
            .ok_or_else(|| {
                unity_catalog_delta_client_api::Error::UnsupportedOperation(
                    "FFI UC commit client requires an assert-table-uuid requirement".to_string(),
                )
            })?
            .to_string();

        let latest_backfilled_version = request.latest_backfilled_version();
        let add_commit = request.staged_commit().cloned();

        // there is a subtle issue here where we need to ensure that the string we use to refer to
        // the commit_info.file_name stays in scope until _after_ the callback returns, so that the
        // KernelStringSlice remains valid. This means we can't get clever with
        // request.commit_info.map to build an Option<Commit>. Rather we just use a closure to hold
        // the common code and call it from a scope where the string remains valid until after the
        // closure finishes
        let send_request = |commit_info| -> ApiResult<()> {
            let c_commit_request = CommitRequest {
                table_id: kernel_string_slice!(table_id),
                commit_info,
                latest_backfilled_version: latest_backfilled_version.into(),
                metadata: None.into(),
                protocol: None.into(),
            };

            match (self.commit_callback)(self.context, c_commit_request) {
                OptionalValue::Some(e) => {
                    let boxed_str = unsafe { e.into_inner() }; // get the string back into
                    // Box<String>
                    let s: String = *boxed_str; // move back onto the stack
                    Err(unity_catalog_delta_client_api::Error::Generic(s))
                }
                OptionalValue::None => Ok(()),
            }
        };

        if let Some(client_commit_info) = add_commit {
            let file_name = client_commit_info.file_name;
            let commit_info = Some(Commit {
                version: client_commit_info.version,
                timestamp: client_commit_info.timestamp,
                file_name: kernel_string_slice!(file_name),
                file_size: client_commit_info.file_size,
                file_modification_timestamp: client_commit_info.file_modification_timestamp,
            });
            send_request(commit_info.into())
        } else {
            send_request(None.into())
        }
    }
}

#[handle_descriptor(target=FfiUCCommitClient, mutable=false, sized=true)]
pub struct SharedFfiUCCommitClient;

/// Get a commit client that will call the passed callbacks when it wants to make a commit. The
/// context will be passed back to the callback when called.
///
/// IMPORTANT: The pointer passed for the context MUST be thread-safe (i.e. be able to be sent
/// between threads safely) and MUST remain valid for as long as the client is used. It is valid to
/// pass NULL as the context.
///
/// # Safety
///
///  Caller is responsible for passing a valid pointer for the callback and a valid context pointer
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_uc_commit_client(
    context: NullableCvoid,
    commit_callback: CCommit,
) -> Handle<SharedFfiUCCommitClient> {
    Arc::new(FfiUCCommitClient {
        context,
        commit_callback,
    })
    .into()
}

/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_uc_commit_client(commit_client: Handle<SharedFfiUCCommitClient>) {
    trace!("released uc commit client");
    unsafe { commit_client.drop_handle() }
}

// we need our own struct here because we want to override the calls to enter the tokio runtime
// before calling into the standard committer
struct FfiUCCommitter<C: UpdateTableClient + LoadTableClient> {
    inner: UCCommitter<C>,
}

impl<C: UpdateTableClient + LoadTableClient + 'static> Committer for FfiUCCommitter<C> {
    fn commit(
        &self,
        engine: &dyn delta_kernel::Engine,
        actions: Box<dyn KernelResultIterator<delta_kernel::FilteredEngineData> + '_>,
        commit_metadata: delta_kernel::committer::CommitMetadata,
    ) -> KernelResult<delta_kernel::committer::CommitResponse> {
        // We hold this guard until the end of the function so we stay in the tokio context until
        // we're done
        let _guard = engine
            .any_ref()
            .downcast_ref::<DefaultEngine<TokioMultiThreadExecutor>>()
            .map(|e| e.enter())
            .or_else(|| {
                engine
                    .any_ref()
                    .downcast_ref::<DefaultEngine<TokioBackgroundExecutor>>()
                    .map(|e| e.enter())
            })
            .ok_or_else(|| {
                delta_kernel::KernelError::generic(
                    "FFIUCCommitter can only be used with the default engine",
                )
            })?;
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn get_winning_commits(
        &self,
        engine: &dyn delta_kernel::Engine,
        table_root: &url::Url,
        conflict_version: delta_kernel::Version,
    ) -> delta_kernel::Result<delta_kernel::WinningCommits> {
        // The UC listing calls `block_in_place`, which panics on a current-thread runtime. The
        // background executor enters a current-thread runtime, so this method returns
        // `Unsupported` there. On the multi-thread executor, the listing runs and
        // `FfiUCCommitClient::load_table` returns its `UnsupportedOperation` error.
        let _guard = engine
            .any_ref()
            .downcast_ref::<DefaultEngine<TokioMultiThreadExecutor>>()
            .map(|e| e.enter())
            .ok_or_else(|| {
                delta_kernel::KernelError::unsupported(
                    "FFI UC winning commit listing requires the multi-threaded executor",
                )
            })?;
        self.inner
            .get_winning_commits(engine, table_root, conflict_version)
    }

    fn is_catalog_committer(&self) -> bool {
        self.inner.is_catalog_committer()
    }

    fn publish(
        &self,
        engine: &dyn delta_kernel::Engine,
        publish_metadata: delta_kernel::committer::PublishMetadata,
    ) -> KernelResult<()> {
        self.inner.publish(engine, publish_metadata)
    }
}

/// Get a commit client that will call the passed callbacks when it wants to make a commit.
///
/// # Safety
///
/// `error_allocators` must point to an initialized [`ErrorAllocators`] for this call. Its context
/// and callbacks must remain valid for every use and support concurrent calls if shared across
/// threads.
///
///  Caller is responsible for passing a valid pointer to a SharedFfiUCCommitClient, obtained via
///  calling [`get_uc_commit_client`], valid KernelStringSlices for `table_id`, `catalog`,
///  `schema`, and `table_name`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_uc_committer(
    commit_client: Handle<SharedFfiUCCommitClient>,
    table_id: KernelStringSlice,
    catalog: KernelStringSlice,
    schema: KernelStringSlice,
    table_name: KernelStringSlice,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<Handle<MutableCommitter>> {
    let result =
        catch_panic(|| get_uc_committer_impl(commit_client, table_id, catalog, schema, table_name));
    unsafe { result.into_extern_result(&*error_allocators) }
}

fn get_uc_committer_impl(
    commit_client: Handle<SharedFfiUCCommitClient>,
    table_id: KernelStringSlice,
    catalog: KernelStringSlice,
    schema: KernelStringSlice,
    table_name: KernelStringSlice,
) -> KernelResult<Handle<MutableCommitter>> {
    let client: Arc<FfiUCCommitClient> = unsafe { commit_client.clone_as_arc() };
    let table_id_str: String = unsafe { TryFromStringSlice::try_from_slice(&table_id) }?;
    let catalog_str: String = unsafe { TryFromStringSlice::try_from_slice(&catalog) }?;
    let schema_str: String = unsafe { TryFromStringSlice::try_from_slice(&schema) }?;
    let table_name_str: String = unsafe { TryFromStringSlice::try_from_slice(&table_name) }?;
    let committer: Box<dyn Committer> = Box::new(FfiUCCommitter {
        inner: UCCommitter::new(
            client,
            table_id_str,
            TableIdentifier::new(catalog_str, schema_str, table_name_str),
        ),
    });
    Ok(committer.into())
}

/// Free a committer obtained via [`get_uc_committer`] that was not passed to a consuming API.
///
/// `update_table_txn_builder_build_with_committer`,
/// `create_table_txn_builder_build_with_committer`, and `snapshot_publish_with_committer`
/// consume the handle. Do not free it afterward.
///
/// # Safety
///
/// Caller is responsible for passing a valid handle obtained via `get_uc_committer`
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_uc_committer(commit_client: Handle<MutableCommitter>) {
    trace!("released uc committer");
    unsafe { commit_client.drop_handle() }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::ffi::c_void;
    use std::ptr::NonNull;
    use std::sync::Arc;

    use delta_kernel::KernelError;
    use delta_kernel_default_engine::DefaultEngineBuilder;
    use unity_catalog_delta_client_api::{
        Commit as ClientCommit, DeltaTableRequirement as ApiRequirement,
        DeltaTableUpdate as ApiUpdate, Error as ApiError,
    };

    use super::*;
    use crate::ffi_test_utils::{TEST_ERROR_ALLOCATORS, ok_or_panic};
    use crate::{OptionalValue, allocate_kernel_string, kernel_string_slice};

    pub(crate) struct TestContext {
        pub(crate) commit_called: bool,
        pub(crate) last_commit_table_id: Option<String>,
        pub(crate) last_staged_filename: Option<String>,
        pub(crate) should_fail_commit: bool,
    }

    pub(crate) fn get_test_context(should_fail_commit: bool) -> NullableCvoid {
        let context = Box::new(TestContext {
            commit_called: false,
            last_commit_table_id: None,
            last_staged_filename: None,
            should_fail_commit,
        });
        NonNull::new(Box::into_raw(context) as *mut c_void)
    }

    // take back ownership of the context. be aware that you therefore cannot call this twice with
    // the same context pointer
    pub(crate) fn recover_test_context(context: NullableCvoid) -> Option<Box<TestContext>> {
        context.map(|context| unsafe { Box::from_raw(context.as_ptr() as *mut TestContext) })
    }

    // get the context without taking ownership
    pub(crate) fn cast_test_context<'a>(context: NullableCvoid) -> Option<&'a mut TestContext> {
        context.map(|ptr| unsafe { &mut *(ptr.as_ptr() as *mut TestContext) })
    }

    #[unsafe(no_mangle)]
    extern "C" fn test_commit_callback(
        context: NullableCvoid,
        request: CommitRequest,
    ) -> OptionalValue<Handle<ExclusiveRustString>> {
        let context = cast_test_context(context).unwrap();

        context.commit_called = true;

        let table_id = unsafe { String::try_from_slice(&request.table_id).unwrap() };

        if let OptionalValue::Some(commit_info) = request.commit_info {
            let file_name = unsafe {
                crate::TryFromStringSlice::try_from_slice(&commit_info.file_name).unwrap()
            };
            context.last_staged_filename = Some(file_name);
        }
        context.last_commit_table_id = Some(table_id.clone());
        if context.should_fail_commit {
            let error_msg = "Test commit failure";
            let error_str = unsafe {
                ok_or_panic(allocate_kernel_string(
                    kernel_string_slice!(error_msg),
                    &TEST_ERROR_ALLOCATORS,
                ))
            };
            OptionalValue::Some(error_str)
        } else {
            OptionalValue::None
        }
    }

    #[test]
    fn test_get_uc_commit_client() {
        let client = unsafe { get_uc_commit_client(None, test_commit_callback) };

        let _client_ref: Arc<FfiUCCommitClient> = unsafe { client.clone_as_arc() };
        unsafe { free_uc_commit_client(client) };
    }

    #[tokio::test]
    async fn test_ffi_uc_commit_client_commit_success() {
        let context = get_test_context(false);

        let client = unsafe { get_uc_commit_client(context, test_commit_callback) };

        let client_arc: Arc<FfiUCCommitClient> = unsafe { client.clone_as_arc() };

        let request = ClientUpdateTableRequest::new(
            vec![ApiRequirement::AssertTableUuid {
                uuid: "test_table_id".to_string(),
            }],
            vec![ApiUpdate::AddCommit {
                commit: ClientCommit {
                    version: 10,
                    timestamp: 2000000000,
                    file_name: "_staged_commits/00000000000000000010.uuid.json".to_string(),
                    file_size: 1024,
                    file_modification_timestamp: 2000000100,
                },
            }],
        )
        .unwrap();

        let target = TableIdentifier::new("test_catalog", "test_schema", "test_table");
        let result: ApiResult<()> = client_arc.update_table(&target, request).await;

        assert!(result.is_ok());

        let context = recover_test_context(context).unwrap();

        assert!(context.commit_called);
        let table_id = context.last_commit_table_id.unwrap();
        assert_eq!(table_id, "test_table_id");
        assert_eq!(
            context.last_staged_filename.unwrap(),
            "_staged_commits/00000000000000000010.uuid.json"
        );

        unsafe { free_uc_commit_client(client) };
    }

    #[tokio::test]
    async fn test_ffi_uc_commit_client_commit_failure() {
        let context = get_test_context(true);

        let client = unsafe { get_uc_commit_client(context, test_commit_callback) };

        let client_arc: Arc<FfiUCCommitClient> = unsafe { client.clone_as_arc() };

        let request = ClientUpdateTableRequest::new(
            vec![ApiRequirement::AssertTableUuid {
                uuid: "test_table_id".to_string(),
            }],
            vec![ApiUpdate::AddCommit {
                commit: ClientCommit {
                    version: 10,
                    timestamp: 2000000000,
                    file_name: "00000000000000000010.uuid.json".to_string(),
                    file_size: 1024,
                    file_modification_timestamp: 2000000100,
                },
            }],
        )
        .unwrap();

        let target = TableIdentifier::new("test_catalog", "test_schema", "test_table");
        let result: ApiResult<()> = client_arc.update_table(&target, request).await;

        assert!(result.is_err());

        let context = recover_test_context(context).unwrap();

        assert!(context.commit_called);

        let error = result.unwrap_err();
        assert!(matches!(error, ApiError::Generic(_)));
        if let unity_catalog_delta_client_api::Error::Generic(msg) = error {
            assert_eq!(msg, "Test commit failure");
        }

        unsafe { free_uc_commit_client(client) };
    }

    #[test]
    fn test_get_uc_committer() {
        let client = unsafe { get_uc_commit_client(None, test_commit_callback) };

        let table_id = "test_table_id";
        let catalog = "test_catalog";
        let schema = "test_schema";
        let table_name = "test_table";
        let committer = unsafe {
            ok_or_panic(get_uc_committer(
                client.shallow_copy(),
                kernel_string_slice!(table_id),
                kernel_string_slice!(catalog),
                kernel_string_slice!(schema),
                kernel_string_slice!(table_name),
                &TEST_ERROR_ALLOCATORS,
            ))
        };

        unsafe {
            free_uc_commit_client(client);
            free_uc_committer(committer);
        }
    }

    fn ffi_uc_committer() -> FfiUCCommitter<FfiUCCommitClient> {
        FfiUCCommitter {
            inner: UCCommitter::new(
                Arc::new(FfiUCCommitClient {
                    context: None,
                    commit_callback: test_commit_callback,
                }),
                "test_table_id",
                TableIdentifier::new("test_catalog", "test_schema", "test_table"),
            ),
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "executes no unsafe; no FFI export is called")]
    fn get_winning_commits_is_unsupported_on_background_executor() {
        let engine = DefaultEngineBuilder::new(Arc::new(
            delta_kernel::object_store::local::LocalFileSystem::new(),
        ))
        .with_task_executor(Arc::new(TokioBackgroundExecutor::new()))
        .build();
        let table_root = url::Url::from_directory_path(std::env::temp_dir()).unwrap();

        let err = ffi_uc_committer()
            .get_winning_commits(&engine, &table_root, 1 /* conflict_version */)
            .unwrap_err();

        assert!(matches!(
            &err,
            delta_kernel::Error::Kernel(inner)
                if matches!(inner.without_backtrace(), KernelError::Unsupported(_))
        ));
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "executes no unsafe; a multi-thread Tokio runtime is expensive under Miri"
    )]
    fn get_winning_commits_reaches_the_uc_listing_on_multi_thread_executor() {
        // The test owns the runtime and never enters it. The executor enters it per call.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let engine = DefaultEngineBuilder::new(Arc::new(
            delta_kernel::object_store::local::LocalFileSystem::new(),
        ))
        .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
            runtime.handle().clone(),
        )))
        .build();
        let table_root = url::Url::from_directory_path(std::env::temp_dir()).unwrap();

        let err = ffi_uc_committer()
            .get_winning_commits(&engine, &table_root, 1 /* conflict_version */)
            .unwrap_err();

        assert!(matches!(
            &err,
            delta_kernel::Error::Kernel(inner)
                if matches!(inner.without_backtrace(), KernelError::Unsupported(_))
        ));
        assert!(
            err.to_string().contains("does not support table loading"),
            "expected the UC listing to run, got: {err}"
        );
    }
}
