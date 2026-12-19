use std::sync::{Arc, Mutex, MutexGuard};

use delta_kernel::commit_range::{
    CommitAction, CommitRange, CommitRangeBuilder, DeltaAction as KernelDeltaAction,
};
use delta_kernel::path::ParsedLogPath;
use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::{KernelError, KernelResult, KernelResultIterator, LogPath, Version};
use delta_kernel_ffi_macros::handle_descriptor;
use url::Url;

use crate::engine_funcs::{ExclusiveFileReadResultIterator, FileReadResultIterator};
use crate::handle::Handle;
use crate::log_path::{FfiLogPath, LogPathArray};
use crate::panic::catch_panic;
use crate::{
    ExternEngine, ExternResult, IntoExternResult, KernelStringSlice, NullableCvoid,
    SharedExternEngine, SharedSnapshot, unwrap_and_parse_path_as_url,
};

#[cfg(feature = "declarative-cdf-in-dev")]
pub mod file_changes;
#[cfg(feature = "declarative-cdf-in-dev")]
pub mod summary;

/// An opaque, shared handle owning a [`CommitRange`] produced by
/// [`commit_range_builder_build`]. The caller owns the handle and must release it with
/// [`free_commit_range`].
#[handle_descriptor(target=CommitRange, mutable=false, sized=true)]
pub struct SharedCommitRange;

/// Opaque builder for constructing a [`CommitRange`] from a table path.
///
/// Create with [`commit_range_builder_for`]. Optionally pin the end of the range with
/// [`commit_range_builder_with_end_version`]. Catalog-managed ranges also use
/// [`commit_range_builder_with_log_tail`] and [`commit_range_builder_with_max_catalog_version`].
/// Relax build-time validation with [`commit_range_builder_with_commit_range_validation`] and
/// choose how [`commit_range_commit_files_next`] reports gaps with
/// [`commit_range_builder_with_fail_on_data_loss`]. Finally, call [`commit_range_builder_build`] to
/// consume the builder and obtain the range, or [`commit_range_builder_into_commit_files`] to
/// open a single-pass listing. To discard the builder without building, call
/// [`free_commit_range_builder`].
pub struct FfiCommitRangeBuilder {
    engine: Arc<dyn ExternEngine>,
    table_root: Url,
    start_version: Version,
    end_version: Option<Version>,
    log_tail: Vec<LogPath>,
    max_catalog_version: Option<Version>,
    commit_range_validation: bool,
    fail_on_data_loss: bool,
}

/// An opaque handle with exclusive (Box-like) ownership of a [`FfiCommitRangeBuilder`].
#[handle_descriptor(target=FfiCommitRangeBuilder, mutable=true, sized=true)]
pub struct ExclusiveCommitRangeBuilder;

fn make_commit_range_builder(
    table_root: Url,
    start_version: Version,
    engine: Arc<dyn ExternEngine>,
) -> Handle<ExclusiveCommitRangeBuilder> {
    Box::new(FfiCommitRangeBuilder {
        engine,
        table_root,
        start_version,
        end_version: None,
        log_tail: Vec::new(),
        max_catalog_version: None,
        commit_range_validation: true,
        fail_on_data_loss: true,
    })
    .into()
}

/// Get a builder for constructing a [`CommitRange`] from a table path, starting at
/// `start_version`.
///
/// The caller owns the returned handle and must eventually call
/// [`commit_range_builder_build`] or [`commit_range_builder_into_commit_files`], or discard it
/// with [`free_commit_range_builder`].
///
/// # Safety
///
/// Caller is responsible for passing a valid path and engine handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_for(
    path: KernelStringSlice,
    start_version: Version,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCommitRangeBuilder>> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let engine_arc = unsafe { engine.clone_as_arc() };
        let url = unsafe { unwrap_and_parse_path_as_url(path) };
        url.map(|url| make_commit_range_builder(url, start_version, engine_arc))
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Pin the end version of the range. When omitted, the range extends to the latest committed
/// version observed at build time.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The input handle is consumed; the returned handle owns
/// the builder with the end version applied.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_with_end_version(
    builder: Handle<ExclusiveCommitRangeBuilder>,
    end_version: Version,
) -> Handle<ExclusiveCommitRangeBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.end_version = Some(end_version);
    builder.into()
}

/// Set the catalog-ratified log tail and maximum catalog-ratified version on the builder.
///
/// # Errors
///
/// Returns an error if `log_tail` does not satisfy the [`FfiSlice`](crate::FfiSlice) contract or
/// contains an invalid log path.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The builder is consumed unconditionally and must not
/// be used or freed after this call. On error, the builder is dropped. The log-tail array and its
/// contents must remain valid for the duration of this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_with_log_tail(
    builder: Handle<ExclusiveCommitRangeBuilder>,
    log_tail: LogPathArray,
    max_catalog_version: Version,
) -> ExternResult<Handle<ExclusiveCommitRangeBuilder>> {
    let engine = unsafe { builder.as_ref() }.engine.clone();
    let result = catch_panic(|| {
        let mut builder = unsafe { builder.into_inner() };
        unsafe { log_tail.log_paths() }.map(|paths| {
            builder.log_tail = paths;
            builder.max_catalog_version = Some(max_catalog_version);
            builder.into()
        })
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Set the maximum catalog-ratified version on the builder.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The input handle is consumed; the returned handle owns
/// the builder with the maximum catalog version applied.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_with_max_catalog_version(
    builder: Handle<ExclusiveCommitRangeBuilder>,
    max_catalog_version: Version,
) -> Handle<ExclusiveCommitRangeBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.max_catalog_version = Some(max_catalog_version);
    builder.into()
}

/// Enable or disable build-time commit range validation. This is by default `true` when you
/// construct a builder.
///
/// When `false`, [`commit_range_builder_build`] lists the available commits without validating the
/// start version or contiguity. This setting is required by
/// [`commit_range_builder_into_commit_files`], whose iterator reports gaps lazily according to
/// [`commit_range_builder_with_fail_on_data_loss`]. Such a relaxed range cannot be
/// read with [`commit_range_commits`], which returns a `CommitRangeError`. Empty and reversed
/// ranges are allowed when validation is disabled.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The input handle is consumed; the returned handle owns
/// the builder with the setting applied.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_with_commit_range_validation(
    builder: Handle<ExclusiveCommitRangeBuilder>,
    commit_range_validation: bool,
) -> Handle<ExclusiveCommitRangeBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.commit_range_validation = commit_range_validation;
    builder.into()
}

/// Set whether [`commit_range_commit_files_next`] fails on missing versions. This is by default
/// `true` when you construct a builder.
///
/// When `true`, a missing start version or a gap through the range's end version surfaces as an
/// error when the commit-files iterator reaches it, provided an observed later commit proves the
/// gap. Without an explicit end version or maximum catalog version, the range ends at the last
/// listed commit, so a trailing gap cannot be detected. When `false`, available commit files are
/// yielded across gaps.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The input handle is consumed; the returned handle owns
/// the builder with the setting applied.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_with_fail_on_data_loss(
    builder: Handle<ExclusiveCommitRangeBuilder>,
    fail_on_data_loss: bool,
) -> Handle<ExclusiveCommitRangeBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.fail_on_data_loss = fail_on_data_loss;
    builder.into()
}

/// Consume the builder and return a [`CommitRange`]. After calling, the builder pointer is no
/// longer valid. The builder is always freed by this call, whether or not it succeeds.
///
/// With commit range validation enabled, returns an error if the resolved version range is invalid
/// (start > end), no commits are available, the listed commits are non-contiguous, or the requested
/// start version is unavailable. Disabling validation allows empty and reversed ranges.
///
/// # Safety
///
/// Caller must pass a valid builder pointer and must not use it again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_build(
    builder: Handle<ExclusiveCommitRangeBuilder>,
) -> ExternResult<Handle<SharedCommitRange>> {
    let engine = unsafe { builder.as_ref() }.engine.clone();
    let result = catch_panic(|| {
        let builder = unsafe { builder.into_inner() };
        let range = into_kernel_builder(*builder)?.build(engine.engine().as_ref())?;
        Ok::<_, KernelError>(Arc::new(range).into())
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Consume an ascending path-based builder with commit range validation disabled and open a
/// single-pass commit-file listing. No materialized range is created. Listing errors and proven
/// version gaps can surface when advancing with [`commit_range_commit_files_next`]. Release the
/// returned iterator with [`free_commit_files_iter`], including when stopping early.
///
/// # Safety
///
/// Caller must pass a valid builder handle. This call consumes it on both success and error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_builder_into_commit_files(
    builder: Handle<ExclusiveCommitRangeBuilder>,
) -> ExternResult<Handle<SharedCommitFilesIterator>> {
    let engine = unsafe { builder.as_ref() }.engine.clone();
    let result = catch_panic(|| {
        let builder = unsafe { builder.into_inner() };
        let files = into_kernel_builder(*builder)?.into_commit_files(engine.engine().as_ref())?;
        Ok::<_, KernelError>(FfiCommitFilesIterator::into_handle(
            Box::new(files),
            engine.clone(),
        ))
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

fn into_kernel_builder(builder: FfiCommitRangeBuilder) -> KernelResult<CommitRangeBuilder> {
    let mut kernel_builder = CommitRange::builder_for(builder.table_root, builder.start_version)
        .with_commit_range_validation(builder.commit_range_validation)
        .with_fail_on_data_loss(builder.fail_on_data_loss);
    if let Some(end_version) = builder.end_version {
        kernel_builder = kernel_builder.with_end_version(end_version);
    }
    if builder.log_tail.is_empty() {
        if let Some(max_catalog_version) = builder.max_catalog_version {
            kernel_builder = kernel_builder.with_max_catalog_version(max_catalog_version);
        }
    } else if let Some(max_catalog_version) = builder.max_catalog_version {
        kernel_builder = kernel_builder.with_log_tail(builder.log_tail, max_catalog_version);
    } else {
        return Err(KernelError::MaxCatalogVersion(
            "Max catalog version is required when providing a log tail.".to_string(),
        ));
    }
    Ok(kernel_builder)
}

/// Free a commit range builder without building a range (e.g. on an error path).
///
/// # Safety
///
/// Caller must pass a valid builder pointer and must not use it again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_commit_range_builder(builder: Handle<ExclusiveCommitRangeBuilder>) {
    unsafe { builder.drop_handle() }
}

/// Free a [`CommitRange`].
///
/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_commit_range(commit_range: Handle<SharedCommitRange>) {
    unsafe { commit_range.drop_handle() }
}

/// FFI-safe mirror of the kernel's [`KernelDeltaAction`]: the Delta log action kinds a caller can
/// request from [`commit_range_commits`].
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeltaAction {
    AddAction = 0,
    RemoveAction = 1,
    MetadataAction = 2,
    ProtocolAction = 3,
    CommitInfoAction = 4,
    CdcAction = 5,
    DomainMetadataAction = 6,
    SetTxnAction = 7,
    CheckpointMetadataAction = 8,
    SidecarAction = 9,
}

impl From<DeltaAction> for KernelDeltaAction {
    fn from(value: DeltaAction) -> Self {
        match value {
            DeltaAction::AddAction => KernelDeltaAction::Add,
            DeltaAction::RemoveAction => KernelDeltaAction::Remove,
            DeltaAction::MetadataAction => KernelDeltaAction::Metadata,
            DeltaAction::ProtocolAction => KernelDeltaAction::Protocol,
            DeltaAction::CommitInfoAction => KernelDeltaAction::CommitInfo,
            DeltaAction::CdcAction => KernelDeltaAction::Cdc,
            DeltaAction::DomainMetadataAction => KernelDeltaAction::DomainMetadata,
            DeltaAction::SetTxnAction => KernelDeltaAction::SetTxn,
            DeltaAction::CheckpointMetadataAction => KernelDeltaAction::CheckpointMetadata,
            DeltaAction::SidecarAction => KernelDeltaAction::Sidecar,
        }
    }
}

impl From<KernelDeltaAction> for DeltaAction {
    fn from(value: KernelDeltaAction) -> Self {
        match value {
            KernelDeltaAction::Add => DeltaAction::AddAction,
            KernelDeltaAction::Remove => DeltaAction::RemoveAction,
            KernelDeltaAction::Metadata => DeltaAction::MetadataAction,
            KernelDeltaAction::Protocol => DeltaAction::ProtocolAction,
            KernelDeltaAction::CommitInfo => DeltaAction::CommitInfoAction,
            KernelDeltaAction::Cdc => DeltaAction::CdcAction,
            KernelDeltaAction::DomainMetadata => DeltaAction::DomainMetadataAction,
            KernelDeltaAction::SetTxn => DeltaAction::SetTxnAction,
            KernelDeltaAction::CheckpointMetadata => DeltaAction::CheckpointMetadataAction,
            KernelDeltaAction::Sidecar => DeltaAction::SidecarAction,
        }
    }
}

/// Copy a C array of [`DeltaAction`] into a `Vec<KernelDeltaAction>`. A null pointer or zero
/// length yields an empty vector.
///
/// # Safety
///
/// `ptr` must point to `len` valid [`DeltaAction`] values that remain valid for this call.
unsafe fn parse_actions(ptr: *const DeltaAction, len: usize) -> Vec<KernelDeltaAction> {
    if ptr.is_null() || len == 0 {
        return Vec::new();
    }
    let slice = unsafe { std::slice::from_raw_parts(ptr, len) };
    slice.iter().map(|action| (*action).into()).collect()
}

/// An opaque, shared handle to a single [`CommitAction`] yielded by [`commit_range_commits_next`].
/// The engine owns each handle passed to its visitor and must release it with
/// [`free_commit_action`].
#[handle_descriptor(target=CommitAction, mutable=false, sized=true)]
pub struct SharedCommitAction;

/// The commit version of this commit action.
///
/// # Safety
///
/// Caller must pass a valid commit action handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_action_version(commit_action: Handle<SharedCommitAction>) -> u64 {
    let commit_action = unsafe { commit_action.as_ref() };
    commit_action.version()
}

/// The commit timestamp (milliseconds since epoch) of this commit action.
///
/// # Safety
///
/// Caller must pass a valid commit action handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_action_timestamp(commit_action: Handle<SharedCommitAction>) -> i64 {
    let commit_action = unsafe { commit_action.as_ref() };
    commit_action.timestamp()
}

/// Get an iterator over this commit's action batches, projected to the read schema requested when
/// the iterator was created (the `actions` passed to [`commit_range_commits`]). Each batch is the
/// raw actions recorded in the commit JSON, with no column-mapping translation applied.
///
/// The caller owns the returned iterator: drain it with [`read_result_next`] and release it with
/// [`free_read_result_iter`].
///
/// # Safety
///
/// Caller is responsible for passing valid commit action and engine handles.
///
/// [`read_result_next`]: crate::engine_funcs::read_result_next
/// [`free_read_result_iter`]: crate::engine_funcs::free_read_result_iter
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_action_get_actions(
    commit_action: Handle<SharedCommitAction>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveFileReadResultIterator>> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let commit_action = unsafe { commit_action.as_ref() };
        let engine_arc = unsafe { engine.clone_as_arc() };
        commit_action_get_actions_impl(commit_action, engine_arc)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

fn commit_action_get_actions_impl(
    commit_action: &CommitAction,
    engine: Arc<dyn ExternEngine>,
) -> KernelResult<Handle<ExclusiveFileReadResultIterator>> {
    let actions = commit_action.get_actions(engine.engine().as_ref())?;
    Ok(FileReadResultIterator::into_handle(actions, engine))
}

/// Free a [`CommitAction`].
///
/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_commit_action(commit_action: Handle<SharedCommitAction>) {
    unsafe { commit_action.drop_handle() }
}

type CommitActionIter = Box<dyn Iterator<Item = delta_kernel::Result<CommitAction>> + Send>;

/// Iterator handle returned by [`commit_range_commits`]. Holds the boxed kernel iterator behind a
/// mutex (so it is safe to share across threads) plus an engine reference for error allocation.
pub struct FfiCommitActionsIterator {
    data: Mutex<CommitActionIter>,
    engine: Arc<dyn ExternEngine>,
}

impl FfiCommitActionsIterator {
    fn lock_iter(&self) -> KernelResult<MutexGuard<'_, CommitActionIter>> {
        self.data
            .lock()
            .map_err(|_| KernelError::generic("poisoned commit-actions iterator mutex"))
    }
}

#[handle_descriptor(target=FfiCommitActionsIterator, mutable=false, sized=true)]
pub struct SharedCommitActionsIterator;

/// Get an iterator over the commits in `commit_range`, yielding one [`CommitAction`] per commit.
/// Use [`commit_range_commits_with_snapshot`] to seed the iterator from a start snapshot instead.
///
/// - `engine`: performs the per-commit JSON reads and allocates errors.
/// - `actions` / `actions_len`: the action kinds to project into each commit's read schema.
///
/// Returns a `CommitRangeError` if the range was built with commit range validation disabled or
/// `actions` is empty, and an error if `actions` contains duplicate kinds. The caller owns the
/// returned iterator and must release it with [`free_commit_actions_iter`].
///
/// # Safety
///
/// Caller is responsible for passing valid handles, and an `actions` pointer to `actions_len`
/// valid [`DeltaAction`] values.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_commits(
    commit_range: Handle<SharedCommitRange>,
    engine: Handle<SharedExternEngine>,
    actions: *const DeltaAction,
    actions_len: usize,
) -> ExternResult<Handle<SharedCommitActionsIterator>> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let commit_range = unsafe { commit_range.as_ref() };
        let engine_arc = unsafe { engine.clone_as_arc() };
        let actions = unsafe { parse_actions(actions, actions_len) };
        commit_range_commits_impl(commit_range, engine_arc, None, actions)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Like [`commit_range_commits`], but seeds the iterator's protocol/metadata from `start_snapshot`.
///
/// The snapshot's version must match the range's anchor (the start version for ascending ranges,
/// the end version for descending ranges).
///
/// Returns a `CommitRangeError` if the range was built with commit range validation disabled, if
/// `actions` is empty, or if `start_snapshot` belongs to a different table or its version does not
/// match the range anchor. Returns an error if `actions` contains duplicate kinds or the table does
/// not support scanning. The caller owns the returned iterator and must release it with
/// [`free_commit_actions_iter`].
///
/// # Safety
///
/// Caller is responsible for passing valid handles, and an `actions` pointer to `actions_len`
/// valid [`DeltaAction`] values.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_commits_with_snapshot(
    commit_range: Handle<SharedCommitRange>,
    engine: Handle<SharedExternEngine>,
    start_snapshot: Handle<SharedSnapshot>,
    actions: *const DeltaAction,
    actions_len: usize,
) -> ExternResult<Handle<SharedCommitActionsIterator>> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let commit_range = unsafe { commit_range.as_ref() };
        let engine_arc = unsafe { engine.clone_as_arc() };
        let start_snapshot = unsafe { start_snapshot.clone_as_arc() };
        let actions = unsafe { parse_actions(actions, actions_len) };
        commit_range_commits_impl(commit_range, engine_arc, Some(start_snapshot), actions)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

fn commit_range_commits_impl(
    commit_range: &CommitRange,
    engine: Arc<dyn ExternEngine>,
    start_snapshot: Option<SnapshotRef>,
    actions: Vec<KernelDeltaAction>,
) -> delta_kernel::Result<Handle<SharedCommitActionsIterator>> {
    let inner = commit_range.commits(engine.engine(), start_snapshot, &actions)?;
    let boxed: CommitActionIter = Box::new(inner);
    let iter = FfiCommitActionsIterator {
        data: Mutex::new(boxed),
        engine,
    };
    Ok(Arc::new(iter).into())
}

/// Call `engine_visitor` with the next [`CommitAction`] in the range, returning `true` if an item
/// was yielded and `false` once the iterator is exhausted. The visitor receives a
/// [`SharedCommitAction`] must free via [`free_commit_action`]. Per-commit protocol validation
/// runs here, so a malformed commit surfaces as an error from this call.
///
/// A panic while advancing the iterator makes it unusable. Free it with
/// [`free_commit_actions_iter`] rather than retrying.
///
/// # Safety
///
/// The iterator must be valid (returned by [`commit_range_commits`]) and not yet freed by
/// [`free_commit_actions_iter`]. The visitor function pointer must be non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_commits_next(
    data: Handle<SharedCommitActionsIterator>,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(
        engine_context: NullableCvoid,
        commit_action: Handle<SharedCommitAction>,
    ),
) -> ExternResult<bool> {
    let data = unsafe { data.as_ref() };
    let result =
        catch_panic(|| commit_range_commits_next_impl(data, engine_context, engine_visitor));
    unsafe { result.into_extern_result(&data.engine.as_ref()) }
}

fn commit_range_commits_next_impl(
    data: &FfiCommitActionsIterator,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(
        engine_context: NullableCvoid,
        commit_action: Handle<SharedCommitAction>,
    ),
) -> delta_kernel::Result<bool> {
    let mut iter = data.lock_iter()?;
    match iter.next().transpose()? {
        Some(commit_action) => {
            (engine_visitor)(engine_context, Arc::new(commit_action).into());
            Ok(true)
        }
        None => Ok(false),
    }
}

/// Free a commit-actions iterator.
///
/// # Safety
///
/// Caller is responsible for passing a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_commit_actions_iter(iter: Handle<SharedCommitActionsIterator>) {
    unsafe { iter.drop_handle() }
}

/// A commit file passed to the [`commit_range_commit_files_next`] visitor.
///
/// The record, and the `location` string it references, are borrowed for the duration of the
/// visitor call only. The engine must copy any value it retains before the visitor returns.
#[repr(C)]
pub struct FfiCommitFile {
    /// The commit version this file holds.
    pub version: Version,
    /// The file's URL location, last-modified time, and size.
    pub file: FfiLogPath,
}

type CommitFileIter = Box<dyn KernelResultIterator<ParsedLogPath>>;

/// Iterator over a single-pass listing. Holds the boxed kernel iterator
/// behind a mutex (so it is safe to share across threads) plus an engine reference for error
/// allocation.
pub struct FfiCommitFilesIterator {
    data: Mutex<CommitFileIter>,
    engine: Arc<dyn ExternEngine>,
}

impl FfiCommitFilesIterator {
    fn into_handle(
        files: CommitFileIter,
        engine: Arc<dyn ExternEngine>,
    ) -> Handle<SharedCommitFilesIterator> {
        Arc::new(Self {
            data: Mutex::new(files),
            engine,
        })
        .into()
    }

    fn next_file(&self) -> KernelResult<Option<ParsedLogPath>> {
        let Ok(mut files) = self.data.lock() else {
            // A previous advance panicked. Never resume the interrupted iterator.
            return Ok(None);
        };
        files.next().transpose()
    }
}

/// Commit-files iterator returned by [`commit_range_builder_into_commit_files`]. Release it with
/// [`free_commit_files_iter`].
#[handle_descriptor(target=FfiCommitFilesIterator, mutable=false, sized=true)]
pub struct SharedCommitFilesIterator;

/// Call `engine_visitor` once with the next commit file, returning `true` if a file was yielded
/// and `false` once the iterator is exhausted. When the iterator was opened with
/// `fail_on_data_loss` enabled, a missing start version or a gap through the range's end version
/// surfaces as an error from this call. After the first error, including a caught panic while
/// advancing the iterator, later calls return `false` without visiting another file.
///
/// The [`FfiCommitFile`] pointer and the location string it references are valid only until the
/// visitor returns. The visitor must not retain them.
///
/// # Safety
///
/// Caller must pass a valid iterator handle and `engine_visitor`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_commit_files_next(
    data: Handle<SharedCommitFilesIterator>,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(engine_context: NullableCvoid, commit_file: *const FfiCommitFile),
) -> ExternResult<bool> {
    let data = unsafe { data.as_ref() };
    let result =
        catch_panic(|| commit_range_commit_files_next_impl(data, engine_context, engine_visitor));
    unsafe { result.into_extern_result(&data.engine.as_ref()) }
}

fn commit_range_commit_files_next_impl(
    data: &FfiCommitFilesIterator,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(engine_context: NullableCvoid, commit_file: *const FfiCommitFile),
) -> KernelResult<bool> {
    let Some(path) = data.next_file()? else {
        return Ok(false);
    };
    let commit_file = FfiCommitFile {
        version: path.version,
        file: FfiLogPath::from_parsed(&path),
    };
    (engine_visitor)(engine_context, &commit_file);
    Ok(true)
}

/// Free a commit-files iterator.
///
/// # Safety
///
/// Caller is responsible for passing a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_commit_files_iter(iter: Handle<SharedCommitFilesIterator>) {
    unsafe { iter.drop_handle() }
}

#[cfg(test)]
mod tests {
    use std::ptr::NonNull;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use delta_kernel::engine::DelegatingEngine;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::{FileMeta, FileSlice, KernelResult, KernelResultIterator, StorageHandler};
    use delta_kernel_default_engine::DefaultEngineBuilder;
    use rstest::rstest;
    use test_utils::{TestAction, actions_to_string, add_commit};

    use super::*;
    use crate::engine_data::engine_data_length;
    use crate::engine_funcs::{free_read_result_iter, read_result_next};
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains,
        assert_extern_result_error_with_message, assert_timestamp_is_recent, build_snapshot,
        error_only_engine_handle, ok_or_panic,
    };
    use crate::log_path::LogPathArray;
    use crate::{
        ExclusiveEngineData, TryFromStringSlice, engine_to_handle, free_engine, free_engine_data,
        free_snapshot, kernel_string_slice,
    };

    /// An in-memory table for the tests of the declarative plans over a commit range.
    #[cfg(feature = "declarative-cdf-in-dev")]
    pub(super) mod in_memory_table {
        use std::sync::Arc;

        use delta_kernel::engine::sync::SyncEngine;
        use delta_kernel::object_store::memory::InMemory;
        use test_utils::add_commit;

        use crate::commit_range::{
            SharedCommitRange, commit_range_builder_build, commit_range_builder_for,
            commit_range_builder_with_end_version,
        };
        use crate::ffi_test_utils::{TEST_ERROR_ALLOCATORS, ok_or_panic};
        use crate::handle::Handle;
        use crate::{SharedExternEngine, engine_to_handle, kernel_string_slice};

        pub(in crate::commit_range) const TABLE_ROOT: &str = "memory:///";
        /// Creates a table with one `id` column.
        pub(in crate::commit_range) const CREATE: &str = concat!(
            r#"{"commitInfo":{"timestamp":0,"operation":"CREATE TABLE"}}"#,
            "\n",
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
            "\n",
            r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{"delta.appendOnly":"false"},"createdTime":1000}}"#,
        );
        /// Adds the file `a`.
        pub(in crate::commit_range) const WRITE: &str = concat!(
            r#"{"commitInfo":{"timestamp":0,"operation":"WRITE","operationMetrics":{"numOutputRows":"3"}}}"#,
            "\n",
            r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1,"dataChange":true}}"#,
        );

        /// An engine with a plan executor over a table whose commits are `commits`, and the range
        /// from `start_version` to the last of them.
        pub(in crate::commit_range) async fn setup(
            commits: &[&str],
            start_version: u64,
        ) -> (Handle<SharedExternEngine>, Handle<SharedCommitRange>) {
            let store = Arc::new(InMemory::new());
            for (version, commit) in commits.iter().enumerate() {
                add_commit(
                    TABLE_ROOT,
                    store.as_ref(),
                    version as u64,
                    commit.to_string(),
                )
                .await
                .unwrap();
            }
            let engine = engine_to_handle(
                Arc::new(SyncEngine::new_with_store(store)),
                TEST_ERROR_ALLOCATORS,
            );
            let range = unsafe {
                let builder = ok_or_panic(commit_range_builder_for(
                    kernel_string_slice!(TABLE_ROOT),
                    start_version,
                    engine.shallow_copy(),
                ));
                let end_version = commits.len() as u64 - 1;
                let builder = commit_range_builder_with_end_version(builder, end_version);
                ok_or_panic(commit_range_builder_build(builder))
            };
            (engine, range)
        }
    }

    /// Build an in-memory engine handle pre-loaded with a metadata-only commit at each version in
    /// `0..=last_version`. Returns `(engine_handle, table_root)`; the caller frees the engine.
    async fn setup_engine_with_commits(
        last_version: u64,
    ) -> (Handle<SharedExternEngine>, &'static str) {
        setup_engine_with_commit_versions(0..=last_version).await
    }

    /// Like [`setup_engine_with_commits`], but writes only the given versions, so callers can
    /// build a log with gaps. `add_commit` is used directly because a missing middle commit is a
    /// malformed state that table builders do not model.
    async fn setup_engine_with_commit_versions(
        versions: impl IntoIterator<Item = u64>,
    ) -> (Handle<SharedExternEngine>, &'static str) {
        let table_root = "memory:///test_table/";
        let storage = Arc::new(InMemory::new());
        for version in versions {
            add_commit(
                table_root,
                storage.as_ref(),
                version,
                actions_to_string(vec![TestAction::Metadata]),
            )
            .await
            .unwrap();
        }
        let engine = DefaultEngineBuilder::new(storage.clone()).build();
        (
            engine_to_handle(Arc::new(engine), TEST_ERROR_ALLOCATORS),
            table_root,
        )
    }

    /// Build a `[start_version, end_version]` commit range handle via the FFI builder API.
    unsafe fn build_range(
        table_root: &str,
        start_version: u64,
        end_version: u64,
        engine: Handle<SharedExternEngine>,
    ) -> Handle<SharedCommitRange> {
        let table_root = kernel_string_slice!(table_root);
        let builder =
            unsafe { ok_or_panic(commit_range_builder_for(table_root, start_version, engine)) };
        let builder = unsafe { commit_range_builder_with_end_version(builder, end_version) };
        unsafe { ok_or_panic(commit_range_builder_build(builder)) }
    }

    /// Engine visitor that reads each commit action's version, assert its timestamp is recent,
    /// then frees the handle.
    extern "C" fn collect_versions_and_assert_timestamp(
        ctx: NullableCvoid,
        commit_action: Handle<SharedCommitAction>,
    ) {
        let versions = unsafe { &mut *(ctx.unwrap().as_ptr() as *mut Vec<u64>) };
        let version = unsafe { commit_action_version(commit_action.shallow_copy()) };
        let timestamp = unsafe { commit_action_timestamp(commit_action.shallow_copy()) };
        assert_timestamp_is_recent(timestamp);
        versions.push(version);
        unsafe { free_commit_action(commit_action) }
    }

    /// Drain a commit-actions iterator, returning the versions yielded in order.
    unsafe fn drain_versions(iter: Handle<SharedCommitActionsIterator>) -> Vec<u64> {
        let mut versions = Vec::<u64>::new();
        let ctx = Some(NonNull::from_mut(&mut versions).cast());
        while unsafe {
            ok_or_panic(commit_range_commits_next(
                iter.shallow_copy(),
                ctx,
                collect_versions_and_assert_timestamp,
            ))
        } {}
        versions
    }

    #[rstest]
    #[case::with_end_version(Some(2), 2)]
    #[case::without_end_version(None, 3)]
    #[tokio::test]
    async fn test_commit_range_builder_build_succeeds(
        #[case] builder_end_version: Option<Version>,
        #[case] expected_end_version: Version,
    ) -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(3).await;

        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        let builder = if let Some(end_version) = builder_end_version {
            unsafe { commit_range_builder_with_end_version(builder, end_version) }
        } else {
            builder
        };
        let range = unsafe { ok_or_panic(commit_range_builder_build(builder)) };

        assert_eq!(unsafe { range.as_ref() }.start_version(), 0);
        assert_eq!(
            unsafe { range.as_ref() }.end_version(),
            expected_end_version
        );

        unsafe { free_commit_range(range) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_range_builder_accepts_catalog_log_tail() -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(1).await;
        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        let staged_path_str = "memory:///test_table/_delta_log/_staged_commits/\
                               00000000000000000001.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json";
        let staged_path = FfiLogPath::new(kernel_string_slice!(staged_path_str), 0, 1);
        let paths = [staged_path];
        let log_tail = LogPathArray {
            ptr: paths.as_ptr(),
            len: paths.len(),
        };

        let builder =
            unsafe { ok_or_panic(commit_range_builder_with_log_tail(builder, log_tail, 1)) };
        let range = unsafe { ok_or_panic(commit_range_builder_build(builder)) };
        assert_eq!(unsafe { range.as_ref() }.end_version(), 1);

        unsafe { free_commit_range(range) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[test]
    fn commit_range_builder_with_log_tail_invalid_slice_consumes_builder() {
        let engine = error_only_engine_handle();
        let table_root = "memory:///test_table/";
        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        let log_tail = LogPathArray {
            ptr: std::ptr::null(),
            len: 1,
        };

        let result = unsafe { commit_range_builder_with_log_tail(builder, log_tail, 0) };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::GenericError,
            Some("Generic delta kernel error: slice pointer is null with length 1"),
        );

        unsafe { free_engine(engine) }
        // No builder cleanup: the call consumes it on error, which Miri's leak check verifies.
    }

    #[tokio::test]
    async fn test_commit_range_builder_rejects_non_contiguous_catalog_log_tail() -> KernelResult<()>
    {
        let (engine, table_root) = setup_engine_with_commits(0).await;
        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        let first_path_str = "memory:///test_table/_delta_log/_staged_commits/\
                              00000000000000000001.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json";
        let first_path = FfiLogPath::new(kernel_string_slice!(first_path_str), 0, 1);
        let second_path_str = "memory:///test_table/_delta_log/_staged_commits/\
                               00000000000000000003.7d17ac10-5cc3-401b-bd1a-9c82dd2ea032.json";
        let second_path = FfiLogPath::new(kernel_string_slice!(second_path_str), 0, 1);
        let paths = [first_path, second_path];
        let log_tail = LogPathArray {
            ptr: paths.as_ptr(),
            len: paths.len(),
        };

        let builder =
            unsafe { ok_or_panic(commit_range_builder_with_log_tail(builder, log_tail, 3)) };
        let result = unsafe { commit_range_builder_build(builder) };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::InvalidLogSegment,
            Some("Log tail versions 1 and 3 are not contiguous"),
        );

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_range_builder_max_catalog_version_bounds_filesystem() -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(3).await;
        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        let builder = unsafe { commit_range_builder_with_max_catalog_version(builder, 1) };
        let range = unsafe { ok_or_panic(commit_range_builder_build(builder)) };
        assert_eq!(unsafe { range.as_ref() }.end_version(), 1);

        unsafe { free_commit_range(range) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_range_builder_for_invalid_path_errors() -> KernelResult<()> {
        let (engine, _) = setup_engine_with_commits(0).await;

        let invalid_path = "not a valid url!";
        let result = unsafe {
            commit_range_builder_for(kernel_string_slice!(invalid_path), 0, engine.shallow_copy())
        };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::InvalidTableLocationError,
            None,
        );

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_free_commit_range_builder() -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(3).await;

        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        unsafe { free_commit_range_builder(builder) }

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_range_builder_build_errors_on_empty_range() -> KernelResult<()> {
        // Table has only v=0, but we request a range starting at v=5: nothing at all is
        // available in [5, latest], so this is EmptyLog, not MissingVersion -- the latter is
        // reserved for a range where something was found, just not starting at v=5.
        let (engine, table_root) = setup_engine_with_commits(0).await;

        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                5,
                engine.shallow_copy(),
            ))
        };
        let result = unsafe { commit_range_builder_build(builder) };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::EmptyLogError,
            Some("No table version found."),
        );

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_range_builder_build_errors_on_start_version_not_found() -> KernelResult<()>
    {
        // Non-contiguous log: v0 and v2 exist, v1 does not. Requesting start=1 is unavailable but a
        // later version remains -> StartVersionNotFound, distinct from EmptyLog.
        let table_root = "memory:///snf_table/";
        let storage = Arc::new(InMemory::new());
        for version in [0u64, 2] {
            add_commit(
                table_root,
                storage.as_ref(),
                version,
                actions_to_string(vec![TestAction::Metadata]),
            )
            .await
            .unwrap();
        }
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(storage).build()),
            TEST_ERROR_ALLOCATORS,
        );

        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                1,
                engine.shallow_copy(),
            ))
        };
        let result = unsafe { commit_range_builder_build(builder) };
        assert_extern_result_error_with_message(result, FFIKernelError::StartVersionNotFound, None);

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[rstest]
    #[case(DeltaAction::AddAction, KernelDeltaAction::Add)]
    #[case(DeltaAction::RemoveAction, KernelDeltaAction::Remove)]
    #[case(DeltaAction::MetadataAction, KernelDeltaAction::Metadata)]
    #[case(DeltaAction::ProtocolAction, KernelDeltaAction::Protocol)]
    #[case(DeltaAction::CommitInfoAction, KernelDeltaAction::CommitInfo)]
    #[case(DeltaAction::CdcAction, KernelDeltaAction::Cdc)]
    #[case(DeltaAction::DomainMetadataAction, KernelDeltaAction::DomainMetadata)]
    #[case(DeltaAction::SetTxnAction, KernelDeltaAction::SetTxn)]
    #[case(
        DeltaAction::CheckpointMetadataAction,
        KernelDeltaAction::CheckpointMetadata
    )]
    #[case(DeltaAction::SidecarAction, KernelDeltaAction::Sidecar)]
    fn test_delta_action_conversion_round_trips(
        #[case] ffi_action: DeltaAction,
        #[case] kernel_action: KernelDeltaAction,
    ) {
        assert_eq!(KernelDeltaAction::from(ffi_action), kernel_action);
        assert_eq!(DeltaAction::from(kernel_action), ffi_action);
    }

    #[rstest]
    #[case::no_snapshot_yields_each_commit(1, false, 0, 1, Some(vec![0, 1]))]
    #[case::no_snapshot_multi_commit_yields_each_commit(3, false, 0, 3, Some(vec![0, 1, 2, 3]))]
    #[case::snapshot_matched_anchor_yields_commit(1, true, 1, 1, Some(vec![1]))]
    #[case::snapshot_mismatched_anchor_errors(1, true, 0, 0, None)]
    #[tokio::test]
    async fn test_commit_range_commits(
        #[case] last_version: u64,
        #[case] with_snapshot: bool,
        #[case] range_start: u64,
        #[case] range_end: u64,
        #[case] expected: Option<Vec<u64>>,
    ) -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(last_version).await;
        let range =
            unsafe { build_range(table_root, range_start, range_end, engine.shallow_copy()) };
        let actions = [DeltaAction::MetadataAction, DeltaAction::ProtocolAction];

        let snapshot = with_snapshot.then(|| unsafe {
            build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy())
        });
        let result = unsafe {
            match &snapshot {
                Some(snapshot) => commit_range_commits_with_snapshot(
                    range.shallow_copy(),
                    engine.shallow_copy(),
                    snapshot.shallow_copy(),
                    actions.as_ptr(),
                    actions.len(),
                ),
                None => commit_range_commits(
                    range.shallow_copy(),
                    engine.shallow_copy(),
                    actions.as_ptr(),
                    actions.len(),
                ),
            }
        };

        match expected {
            Some(expected_versions) => {
                let iter = ok_or_panic(result);
                let versions = unsafe { drain_versions(iter.shallow_copy()) };
                assert_eq!(versions, expected_versions);
                unsafe { free_commit_actions_iter(iter) }
            }
            None => {
                assert_extern_result_error_with_message(
                    result,
                    FFIKernelError::CommitRangeError,
                    None,
                );
            }
        }

        if let Some(snapshot) = snapshot {
            unsafe { free_snapshot(snapshot) }
        }
        unsafe { free_commit_range(range) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_range_commits_errors_on_relaxed_range() -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(1).await;
        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        let builder = unsafe { commit_range_builder_with_commit_range_validation(builder, false) };
        let range = unsafe { ok_or_panic(commit_range_builder_build(builder)) };
        let actions = [DeltaAction::AddAction];

        let result = unsafe {
            commit_range_commits(
                range.shallow_copy(),
                engine.shallow_copy(),
                actions.as_ptr(),
                actions.len(),
            )
        };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::CommitRangeError,
            Some("Commit range error: Commit action iteration is not supported for this range"),
        );

        unsafe { free_commit_range(range) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_range_commits_errors_on_empty_actions() -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(1).await;
        let range = unsafe { build_range(table_root, 0, 1, engine.shallow_copy()) };

        let result = unsafe {
            commit_range_commits(
                range.shallow_copy(),
                engine.shallow_copy(),
                std::ptr::null(),
                0,
            )
        };
        assert_extern_result_error_with_message(result, FFIKernelError::CommitRangeError, None);

        unsafe { free_commit_range(range) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    /// Context for [`drain_commit_actions`]: the engine handle used to fetch each commit's action
    /// batches, plus a running total of action rows read across all commits.
    struct GetActionsCtx {
        engine: Handle<SharedExternEngine>,
        total_rows: usize,
    }

    /// Engine visitor that calculuates `EngineData` batch's row to an accumulator, then free the
    /// batch.
    extern "C" fn count_rows(ctx: NullableCvoid, data: Handle<ExclusiveEngineData>) {
        let total = unsafe { &mut *(ctx.unwrap().as_ptr() as *mut usize) };
        let mut data = data;
        *total += unsafe { engine_data_length(&mut data) };
        unsafe { free_engine_data(data) }
    }

    /// Engine visitor that read one commit's action batches via [`commit_action_get_actions`],
    /// accumulating their row count, then free the read-result iterator and the commit action.
    extern "C" fn drain_commit_actions(ctx: NullableCvoid, action: Handle<SharedCommitAction>) {
        let ctx = unsafe { &mut *(ctx.unwrap().as_ptr() as *mut GetActionsCtx) };
        let iter = unsafe {
            ok_or_panic(commit_action_get_actions(
                action.shallow_copy(),
                ctx.engine.shallow_copy(),
            ))
        };
        let rows_ctx = Some(NonNull::from_mut(&mut ctx.total_rows).cast());
        while unsafe { ok_or_panic(read_result_next(iter.shallow_copy(), rows_ctx, count_rows)) } {}
        unsafe { free_read_result_iter(iter) }
        unsafe { free_commit_action(action) }
    }

    #[tokio::test]
    async fn test_commit_action_get_actions_yields_action_batches() -> KernelResult<()> {
        let (engine, table_root) = setup_engine_with_commits(1).await;
        let range = unsafe { build_range(table_root, 0, 1, engine.shallow_copy()) };

        let actions = [DeltaAction::MetadataAction];
        let iter = unsafe {
            ok_or_panic(commit_range_commits(
                range.shallow_copy(),
                engine.shallow_copy(),
                actions.as_ptr(),
                actions.len(),
            ))
        };

        let mut ctx = GetActionsCtx {
            engine: unsafe { engine.shallow_copy() },
            total_rows: 0,
        };
        let ctx_ptr = Some(NonNull::from_mut(&mut ctx).cast());
        while unsafe {
            ok_or_panic(commit_range_commits_next(
                iter.shallow_copy(),
                ctx_ptr,
                drain_commit_actions,
            ))
        } {}

        assert_eq!(ctx.total_rows, 6);

        unsafe { free_commit_actions_iter(iter) }
        unsafe { free_commit_range(range) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    type CollectedCommitFile = (Version, String, i64, u64);

    /// Engine visitor that copies each borrowed commit-file record into a
    /// `Vec<CollectedCommitFile>` context.
    extern "C" fn commit_file_visitor(ctx: NullableCvoid, commit_file: *const FfiCommitFile) {
        let files = unsafe { &mut *(ctx.unwrap().as_ptr() as *mut Vec<CollectedCommitFile>) };
        let commit_file = unsafe { &*commit_file };
        let location = unsafe { String::try_from_slice(commit_file.file.location()) }.unwrap();
        files.push((
            commit_file.version,
            location,
            commit_file.file.last_modified(),
            commit_file.file.size(),
        ));
    }

    struct ListingDropMarker(Arc<AtomicBool>);

    impl Drop for ListingDropMarker {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct InstrumentedListing {
        pulls: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
    }

    impl StorageHandler for InstrumentedListing {
        fn list_from(
            &self,
            _path: &Url,
            _end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            let pulls = self.pulls.clone();
            let marker = ListingDropMarker(self.dropped.clone());
            let mut version = 0;
            Ok(Box::new(std::iter::from_fn(move || {
                let _keep_alive = &marker;
                pulls.fetch_add(1, Ordering::SeqCst);
                if version == 2 {
                    return None;
                }
                let path = format!("memory:///test_table/_delta_log/{version:020}.json");
                version += 1;
                Some(Ok(FileMeta::new(Url::parse(&path).unwrap(), 123, 456)))
            })))
        }

        fn read_files(
            &self,
            _: Vec<FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<bytes::Bytes>>> {
            panic!("unexpected read")
        }
        fn copy_atomic(&self, _: &Url, _: &Url) -> KernelResult<()> {
            panic!("unexpected copy")
        }
        fn put(&self, _: &Url, _: bytes::Bytes, _: bool) -> KernelResult<()> {
            panic!("unexpected put")
        }
        fn head(&self, _: &Url) -> KernelResult<FileMeta> {
            panic!("unexpected head")
        }
        fn delete(&self, _: &Url) -> KernelResult<()> {
            panic!("unexpected delete")
        }
    }

    #[test]
    fn single_pass_ffi_listing_pulls_on_visit_and_drops_on_early_free() {
        // GIVEN: an instrumented storage listing with more commits than the caller needs.
        let pulls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let storage = Arc::new(InstrumentedListing {
            pulls: pulls.clone(),
            dropped: dropped.clone(),
        });
        let base = Arc::new(DefaultEngineBuilder::new(Arc::new(InMemory::new())).build());
        let engine = engine_to_handle(
            Arc::new(DelegatingEngine::new(base).with_storage_handler(storage)),
            TEST_ERROR_ALLOCATORS,
        );
        let table_root = "memory:///test_table/";
        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        let builder = unsafe { commit_range_builder_with_commit_range_validation(builder, false) };

        // WHEN: the C export opens the listing and the caller releases its engine handle.
        let iter = unsafe { ok_or_panic(commit_range_builder_into_commit_files(builder)) };
        unsafe { free_engine(engine) }
        assert_eq!(pulls.load(Ordering::SeqCst), 0);
        assert!(!dropped.load(Ordering::SeqCst));

        // THEN: one visit pulls one entry and returns its complete metadata.
        let mut files = Vec::<CollectedCommitFile>::new();
        let ctx = Some(NonNull::from(&mut files).cast());
        assert!(unsafe {
            ok_or_panic(commit_range_commit_files_next(
                iter.shallow_copy(),
                ctx,
                commit_file_visitor,
            ))
        });
        assert_eq!(pulls.load(Ordering::SeqCst), 1);
        assert_eq!(
            files,
            vec![(
                0,
                "memory:///test_table/_delta_log/00000000000000000000.json".to_string(),
                123,
                456
            )]
        );
        assert!(!dropped.load(Ordering::SeqCst));

        // WHEN: the caller stops without exhausting the listing.
        unsafe { free_commit_files_iter(iter) }
        // THEN: the listing is dropped without pulling the remaining entries.
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(pulls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn single_pass_ffi_listing_rejects_default_validation_and_consumes_builder() {
        // GIVEN: a builder with its default validation enabled.
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(Arc::new(InMemory::new())).build()),
            TEST_ERROR_ALLOCATORS,
        );
        let engine_ref = unsafe { engine.clone_as_arc() };
        let initial_refs = Arc::strong_count(&engine_ref);
        let table_root = "memory:///test_table/";
        let builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        assert_eq!(Arc::strong_count(&engine_ref), initial_refs + 1);

        // WHEN: the C export consumes the builder to open a listing.
        let result = unsafe { commit_range_builder_into_commit_files(builder) };

        // THEN: it reports the mapped validation error and releases the builder's engine reference.
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::CommitRangeError,
            Some(
                "Commit range error: Single-pass commit file listing requires disabled commit range validation",
            ),
        );
        assert_eq!(Arc::strong_count(&engine_ref), initial_refs);
        unsafe { free_engine(engine) }
    }

    #[test]
    fn commit_actions_next_reports_panic_and_poisons_iterator() {
        // GIVEN: an iterator that panics before yielding a commit action.
        let engine = unsafe { error_only_engine_handle().into_inner() };
        let actions = std::iter::from_fn(|| panic!("commit action iterator panicked"));
        let iter: Handle<SharedCommitActionsIterator> = Arc::new(FfiCommitActionsIterator {
            data: Mutex::new(Box::new(actions)),
            engine,
        })
        .into();
        let mut versions = Vec::<u64>::new();
        let ctx = Some(NonNull::from_mut(&mut versions).cast());
        let next = || unsafe {
            commit_range_commits_next(
                iter.shallow_copy(),
                ctx,
                collect_versions_and_assert_timestamp,
            )
        };

        // WHEN: the caller advances the iterator across the FFI boundary.
        let result = next();

        // THEN: it receives the panic error and can release the iterator without resuming it.
        assert_extern_result_error_contains(
            result,
            FFIKernelError::InternalError,
            "commit action iterator panicked",
        );
        assert_extern_result_error_contains(
            next(),
            FFIKernelError::GenericError,
            "poisoned commit-actions iterator mutex",
        );
        assert!(versions.is_empty());
        unsafe { free_commit_actions_iter(iter) };
    }

    #[test]
    fn commit_files_next_reports_a_panic_once() {
        // GIVEN: advancing the listing panics before it can yield a file.
        let listing = std::iter::from_fn(|| panic!("storage listing panicked"));
        let engine = unsafe { error_only_engine_handle().into_inner() };
        let iter = FfiCommitFilesIterator::into_handle(Box::new(listing), engine);
        let mut visited = Vec::<CollectedCommitFile>::new();
        let ctx = Some(NonNull::from(&mut visited).cast());
        let next = || unsafe {
            commit_range_commit_files_next(iter.shallow_copy(), ctx, commit_file_visitor)
        };

        // WHEN: the caller advances the iterator across the FFI boundary.
        assert_extern_result_error_contains(
            next(),
            FFIKernelError::InternalError,
            "storage listing panicked",
        );

        // THEN: later advances return false without resuming the listing or calling the visitor.
        assert!(!ok_or_panic(next()));
        assert!(!ok_or_panic(next()));
        assert!(visited.is_empty());
        unsafe { free_commit_files_iter(iter) }
    }

    #[rstest]
    #[case::no_fail_on_data_loss_skips_gap(vec![0, 1, 3], None, false, &[0, 1, 3], None)]
    #[case::fail_on_data_loss_reports_gap(
        vec![0, 1, 3],
        None,
        true,
        &[0, 1],
        Some("Table version 2 is missing or unavailable for this log operation.")
    )]
    #[case::fail_on_data_loss_ends_without_proven_gap(vec![0, 1], Some(2), true, &[0, 1], None)]
    #[case::fail_on_data_loss_reports_proven_missing_end_version(
        vec![0, 1, 3],
        Some(2),
        true,
        &[0, 1],
        Some("Table version 2 is missing or unavailable for this log operation.")
    )]
    #[tokio::test]
    async fn test_commit_range_commit_files_relaxed_range_with_gap(
        #[case] commit_versions: Vec<Version>,
        #[case] end_version: Option<Version>,
        #[case] fail_on_data_loss: bool,
        #[case] expected_versions: &[Version],
        #[case] expected_error: Option<&str>,
    ) -> KernelResult<()> {
        // GIVEN: a log with the requested versions and gap policy.
        let (engine, table_root) = setup_engine_with_commit_versions(commit_versions).await;
        let mut builder = unsafe {
            ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(table_root),
                0,
                engine.shallow_copy(),
            ))
        };
        if let Some(end_version) = end_version {
            builder = unsafe { commit_range_builder_with_end_version(builder, end_version) };
        }
        let builder = unsafe { commit_range_builder_with_commit_range_validation(builder, false) };
        let builder =
            unsafe { commit_range_builder_with_fail_on_data_loss(builder, fail_on_data_loss) };

        // WHEN: open the iterator and release the engine handle.
        let iter = unsafe { ok_or_panic(commit_range_builder_into_commit_files(builder)) };
        unsafe { free_engine(engine) }

        // THEN: the iterator still delivers the expected metadata and reports a proven gap only
        // once.
        let commit_size = actions_to_string(vec![TestAction::Metadata]).len() as u64;
        let mut files = Vec::<CollectedCommitFile>::new();
        for expected_version in expected_versions {
            let ctx = Some(NonNull::from(&mut files).cast());
            assert!(unsafe {
                ok_or_panic(commit_range_commit_files_next(
                    iter.shallow_copy(),
                    ctx,
                    commit_file_visitor,
                ))
            });
            let (version, location, last_modified, size) = files.last().unwrap();
            assert_eq!(version, expected_version);
            assert_eq!(
                *location,
                format!("{table_root}_delta_log/{expected_version:020}.json")
            );
            assert_timestamp_is_recent(*last_modified);
            assert_eq!(*size, commit_size);
        }
        let ctx = Some(NonNull::from(&mut files).cast());
        let last = unsafe {
            commit_range_commit_files_next(iter.shallow_copy(), ctx, commit_file_visitor)
        };
        match expected_error {
            Some(message) => assert_extern_result_error_with_message(
                last,
                FFIKernelError::MissingVersionError,
                Some(message),
            ),
            None => assert!(!ok_or_panic(last)),
        }
        // Exhausted, or fused after the error.
        assert!(!unsafe {
            ok_or_panic(commit_range_commit_files_next(
                iter.shallow_copy(),
                ctx,
                commit_file_visitor,
            ))
        });
        assert_eq!(files.len(), expected_versions.len());

        unsafe { free_commit_files_iter(iter) }
        Ok(())
    }
}
