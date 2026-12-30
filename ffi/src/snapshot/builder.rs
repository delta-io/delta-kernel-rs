//! Builders for constructing and updating snapshots.

use std::num::NonZeroU64;
use std::sync::Arc;

use delta_kernel::snapshot::{IncrementalReplay, Snapshot, SnapshotHint, SnapshotRef};
use delta_kernel::{Engine, KernelError, KernelResult, LogPath, Version};
use delta_kernel_ffi_macros::handle_descriptor;
use url::Url;

use super::hint;
use crate::error::{ExternResult, FfiAllocator, IntoExternResult};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::{
    ExternEngine, KernelStringSlice, SharedExternEngine, SharedSnapshot, log_path,
    unwrap_and_parse_path_as_url,
};

/// Opaque builder for constructing a [`SharedSnapshot`].
///
/// Create with [`get_snapshot_builder`] (from a table path) or [`get_snapshot_builder_from`]
/// (incrementally from an existing snapshot). Configure with [`snapshot_builder_with_version`],
/// [`snapshot_builder_with_incremental_crc_replay`], [`snapshot_builder_with_log_tail`], and
/// [`snapshot_builder_with_max_catalog_version`] (for catalog-managed tables). Builders returned
/// by [`get_snapshot_builder`] may also set [`snapshot_builder_with_checkpoint_search_batch_size`]
/// or receive a complete typed snapshot hint with [`hint::snapshot_builder_with_snapshot_hint`].
/// Use [`snapshot_builder_with_correlation_id`] to associate the build's metrics with a
/// caller-supplied identifier. Finally, call [`snapshot_builder_build`] to consume the builder and
/// obtain the snapshot. If you need to discard the builder without building, call
/// [`free_snapshot_builder`].
pub struct FfiSnapshotBuilder {
    pub(super) engine: Arc<dyn ExternEngine>,
    pub(super) source: FfiSnapshotBuilderSource,
    version: Option<Version>,
    correlation_id: Option<String>,
    incremental_replay: IncrementalReplay,
    log_tail: Vec<LogPath>,
    max_catalog_version: Option<Version>,
    checkpoint_search_batch_size: Option<NonZeroU64>,
    pub(super) snapshot_hint: Option<Box<SnapshotHint>>,
}

/// An opaque handle with exclusive (Box-like) ownership of a [`FfiSnapshotBuilder`].
#[handle_descriptor(target=FfiSnapshotBuilder, mutable=true, sized=true)]
pub struct ExclusiveSnapshotBuilder;

/// Controls whether a snapshot build advances a stale CRC by replaying later commits.
///
/// A CRC at the target version is used regardless of this setting. See [`IncrementalReplay`] for
/// the effect of each mode. The default is [`FfiIncrementalReplay::Disabled`].
///
/// cbindgen:prefix-with-name=true
#[derive(Clone, Copy)]
#[repr(C)]
pub enum FfiIncrementalReplay {
    /// Do not advance a stale CRC.
    Disabled,
    /// Advance only when the CRC is at most this many commits behind the target version.
    UpToCommits(u64),
    /// Advance a stale CRC regardless of its distance from the target version.
    Unlimited,
}

impl From<FfiIncrementalReplay> for IncrementalReplay {
    fn from(mode: FfiIncrementalReplay) -> Self {
        match mode {
            FfiIncrementalReplay::Disabled => Self::Disabled,
            FfiIncrementalReplay::UpToCommits(commits) => Self::UpToCommits(commits),
            FfiIncrementalReplay::Unlimited => Self::Unlimited,
        }
    }
}

/// Get a builder for creating a [`SharedSnapshot`] from a table path.
///
/// Use [`snapshot_builder_with_version`] to pin a specific version, then call
/// [`snapshot_builder_build`] to obtain the snapshot. The caller owns the returned handle and must
/// eventually call either [`snapshot_builder_build`] to produce a [`SharedSnapshot`], or
/// [`free_snapshot_builder`] to drop it without building.
///
/// # Safety
///
/// Caller is responsible for passing a valid path and engine handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_snapshot_builder(
    path: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {
    let engine_ref = unsafe { engine.as_ref() };
    let engine_arc = unsafe { engine.clone_as_arc() };
    let result = catch_panic(|| {
        let url = unsafe { unwrap_and_parse_path_as_url(path) }?;
        let source = FfiSnapshotBuilderSource::TableRoot(url);
        make_snapshot_builder(source, engine_arc)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Get a builder for incrementally updating an existing snapshot.
///
/// This avoids re-reading the full log. Use [`snapshot_builder_with_version`] to target a specific
/// version, then call [`snapshot_builder_build`] to obtain the updated snapshot. The caller owns
/// the returned handle and must eventually call either [`snapshot_builder_build`] to produce a
/// [`SharedSnapshot`], or [`free_snapshot_builder`] to drop it without building.
///
/// # Safety
///
/// Caller is responsible for passing valid handles.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_snapshot_builder_from(
    prev_snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {
    let engine_ref = unsafe { engine.as_ref() };
    let engine_arc = unsafe { engine.clone_as_arc() };
    let snapshot_arc = unsafe { prev_snapshot.clone_as_arc() };
    let result = catch_panic(|| {
        make_snapshot_builder(
            FfiSnapshotBuilderSource::ExistingSnapshot(snapshot_arc),
            engine_arc,
        )
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Sets an explicit target version on a snapshot builder. When omitted, a hinted build uses the
/// hinted version. An ordinary build uses `max_catalog_version` when configured, otherwise it
/// discovers the latest version using the filesystem and any tail supplied through
/// [`snapshot_builder_with_log_tail`].
/// A hint and explicit target must match or build returns `InvalidSnapshotHint`.
///
/// An explicit target does not require a catalog bound solely because that version is
/// catalog-managed. An explicit target must not exceed a supplied catalog bound.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The input handle is consumed; the returned handle owns
/// the builder with the target version applied.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_with_version(
    builder: Handle<ExclusiveSnapshotBuilder>,
    version: Version,
) -> Handle<ExclusiveSnapshotBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.version = Some(version);
    builder.into()
}

/// Attach a caller-supplied identifier to this snapshot build's metric events.
///
/// Copies the identifier before returning. Repeated calls replace the previous value; an empty
/// value clears it. Invalid UTF-8 or a null pointer with nonzero length returns an error.
///
/// # Safety
///
/// `builder` must be a valid handle. It is consumed on both success and error and must not be
/// used or freed afterward. The caller owns the returned builder on success. `correlation_id`
/// is borrowed for this call. If its pointer is non-null, it must address `len` readable bytes
/// until the call returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_with_correlation_id(
    builder: Handle<ExclusiveSnapshotBuilder>,
    correlation_id: KernelStringSlice,
) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {
    let mut builder = unsafe { builder.into_inner() };
    let engine = builder.engine.clone();
    let result = catch_panic(|| {
        unsafe { correlation_id.try_to_string() }.map(|id| {
            builder.correlation_id = Some(id).filter(|id| !id.is_empty());
            builder.into()
        })
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Set the replay mode for advancing a stale CRC during a fresh or incremental snapshot build.
/// By default, stale CRC replay is disabled. A resolved CRC provides file
/// statistics, domain metadata, and set transactions to subsequent operations.
///
/// Setting a non-disabled mode (Disabled or UpToCommits(0)) is mutually exclusive with providing a
/// snapshot hint, and [`snapshot_builder_build`] returns an error if that occurs.
///
/// # Safety
///
/// Caller must pass a valid builder handle and mode tag. The input handle is consumed; the
/// returned handle owns the builder with the replay mode applied.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_with_incremental_crc_replay(
    builder: Handle<ExclusiveSnapshotBuilder>,
    mode: FfiIncrementalReplay,
) -> Handle<ExclusiveSnapshotBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.incremental_replay = mode.into();
    builder.into()
}

/// Set the catalog-supplied log tail on a snapshot builder.
///
/// A nonempty tail must be an ascending, contiguous sequence of commits without duplicates.
/// For replay, it replaces filesystem commit files from its first version onward, including
/// filesystem commits newer than the tail.
///
/// Staged commits supplied in the tail must have been ratified by the managing catalog and require
/// [`snapshot_builder_with_max_catalog_version`] even with an explicit target. See that function
/// for constraints on the last tail version when a bound is supplied.
///
/// # Errors
///
/// Returns an error if `log_tail` does not satisfy the [`crate::FfiSlice`] contract or contains an
/// invalid log path.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The builder is consumed unconditionally and must not
/// be used or freed after this call. On error, the builder is dropped. The `log_tail` array and its
/// contents must follow the [`crate::FfiSlice`] contract and remain valid for the duration of this
/// call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_with_log_tail(
    builder: Handle<ExclusiveSnapshotBuilder>,
    log_tail: log_path::LogPathArray,
) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {
    let mut builder = unsafe { builder.into_inner() };
    let engine_arc = builder.engine.clone();
    let engine_ref = engine_arc.as_ref();
    let result = catch_panic(|| {
        unsafe { snapshot_builder_with_log_tail_impl(&mut builder, log_tail) }
            .map(|_| builder.into())
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Bound the snapshot version to what the catalog has ratified.
///
/// Without an explicit target, this selects the catalog version even if newer filesystem commits
/// exist. An explicit target must not exceed the bound. These rules apply whether or not the
/// resulting snapshot is catalog-managed.
///
/// Supply the catalog's bound when loading its latest ratified version, including a downgrade.
/// An empty catalog tail does not remove this requirement. A latest version request that returns
/// a catalog-managed snapshot without a bound fails with `MaxCatalogVersionError`.
///
/// With a bound and no explicit target, the last log-tail entry, if any, must match the bound.
/// With an explicit target, the last entry, if any, must be at least the target version.
/// See [`snapshot_builder_with_log_tail`] for staged-commit input requirements.
///
/// # Safety
///
/// Caller must pass a valid builder handle. The input handle is consumed; the returned handle owns
/// the builder with the maximum catalog version applied.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_with_max_catalog_version(
    builder: Handle<ExclusiveSnapshotBuilder>,
    max_catalog_version: Version,
) -> Handle<ExclusiveSnapshotBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.max_catalog_version = Some(max_catalog_version);
    builder.into()
}

/// Set the number of versions listed per window when the build searches backward for a checkpoint.
///
/// The search runs when the build has a target version, from [`snapshot_builder_with_version`] or
/// [`snapshot_builder_with_max_catalog_version`], and the `_last_checkpoint` hint is missing or
/// newer than that target, or when the checkpoint the hint names is missing or incomplete and no
/// newer complete checkpoint exists. On a log with every commit after the newest checkpoint at or
/// below the target, the window size changes how many files and listings the search needs, never
/// which checkpoint is selected; when commits are missing, it can change which error the build
/// returns. Defaults to 1000 versions. Has no effect on builds with a snapshot hint, which do not
/// list the log. See
/// [`SnapshotBuilder::with_checkpoint_search_batch_size`] for guidance on choosing a size.
///
/// # Errors
///
/// Returns an `UnsupportedError` if `batch_size` is zero, or if the builder was created by
/// [`get_snapshot_builder_from`], whose incremental builds never search for a checkpoint.
///
/// [`SnapshotBuilder::with_checkpoint_search_batch_size`]: delta_kernel::snapshot::SnapshotBuilder::with_checkpoint_search_batch_size
///
/// # Safety
///
/// Caller must pass a valid builder handle. The builder is consumed on both success and error and
/// must not be used or freed afterward. The caller owns the returned builder on success.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_with_checkpoint_search_batch_size(
    builder: Handle<ExclusiveSnapshotBuilder>,
    batch_size: u64,
) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {
    let engine = unsafe { builder.as_ref() }.engine.clone();
    let result = catch_panic(|| {
        let mut builder = unsafe { builder.into_inner() };
        snapshot_builder_with_checkpoint_search_batch_size_impl(&mut builder, batch_size)
            .map(|_| builder.into())
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Consume the builder and return a snapshot. After calling, the builder pointer is _no longer
/// valid_. The builder is always freed by this call, whether or not it succeeds.
///
/// Failures that [`SnapshotBuilder::build`] reports as Delta errors go to the
/// `allocate_delta_error` callback; all other failures go to `allocate_kernel_error`. For example,
/// a latest-version build of a table root without a Delta log reports `DELTA_PATH_DOES_NOT_EXIST`,
/// while the same build with [`snapshot_builder_with_version`] reports either `EmptyLogError` or
/// `MissingVersionError`, so callers should handle both. A local table path that does not exist
/// fails earlier, when [`get_snapshot_builder`] or engine construction parses it, with
/// `InvalidTableLocationError`.
///
/// [`SnapshotBuilder::build`]: delta_kernel::snapshot::SnapshotBuilder::build
///
/// # Safety
///
/// Caller must pass a valid builder pointer and must not use it again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_builder_build(
    mut builder: Handle<ExclusiveSnapshotBuilder>,
) -> ExternResult<Handle<SharedSnapshot>> {
    // Clone the engine Arc before consuming the handle so we can still use it for error reporting
    let engine_arc = unsafe { builder.as_mut() }.engine.clone();
    let allocator = unsafe { FfiAllocator::new(engine_arc) };
    let builder_box = unsafe { builder.into_inner() };
    let result = catch_panic(|| snapshot_builder_build_impl(*builder_box));
    unsafe { result.into_extern_result(&allocator) }
}

/// Free a snapshot builder without building a snapshot (e.g. on an error path).
///
/// # Safety
///
/// Caller must pass a valid builder pointer and must not use it again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_snapshot_builder(builder: Handle<ExclusiveSnapshotBuilder>) {
    unsafe { builder.drop_handle() }
}

pub(super) enum FfiSnapshotBuilderSource {
    TableRoot(Url),
    ExistingSnapshot(SnapshotRef),
}

fn make_snapshot_builder(
    source: FfiSnapshotBuilderSource,
    engine: Arc<dyn ExternEngine>,
) -> KernelResult<Handle<ExclusiveSnapshotBuilder>> {
    Ok(Box::new(FfiSnapshotBuilder {
        engine,
        source,
        version: None,
        correlation_id: None,
        incremental_replay: IncrementalReplay::Disabled,
        log_tail: Vec::new(),
        max_catalog_version: None,
        checkpoint_search_batch_size: None,
        snapshot_hint: None,
    })
    .into())
}

fn snapshot_builder_with_checkpoint_search_batch_size_impl(
    builder: &mut FfiSnapshotBuilder,
    batch_size: u64,
) -> KernelResult<()> {
    if let FfiSnapshotBuilderSource::ExistingSnapshot(_) = builder.source {
        return Err(KernelError::unsupported(
            "A checkpoint search batch size cannot be used with get_snapshot_builder_from",
        ));
    }
    let batch_size = NonZeroU64::new(batch_size)
        .ok_or_else(|| KernelError::unsupported("checkpoint search batch size must be > 0"))?;
    builder.checkpoint_search_batch_size = Some(batch_size);
    Ok(())
}

unsafe fn snapshot_builder_with_log_tail_impl(
    builder: &mut FfiSnapshotBuilder,
    log_tail: log_path::LogPathArray,
) -> KernelResult<()> {
    builder.log_tail = unsafe { log_tail.log_paths() }?;
    Ok(())
}

fn snapshot_builder_build_impl(
    builder: FfiSnapshotBuilder,
) -> delta_kernel::Result<Handle<SharedSnapshot>> {
    let FfiSnapshotBuilder {
        engine,
        source,
        version,
        correlation_id,
        incremental_replay,
        log_tail,
        max_catalog_version,
        checkpoint_search_batch_size,
        snapshot_hint,
    } = builder;
    let engine = engine.engine();

    struct BuildOptions {
        version: Option<Version>,
        correlation_id: Option<String>,
        incremental_replay: IncrementalReplay,
        log_tail: Vec<LogPath>,
        max_catalog_version: Option<Version>,
        snapshot_hint: Option<Box<SnapshotHint>>,
    }

    fn build<Mode>(
        mut builder: delta_kernel::snapshot::SnapshotBuilder<Mode>,
        engine: &dyn Engine,
        options: BuildOptions,
        apply_snapshot_hint: impl FnOnce(
            delta_kernel::snapshot::SnapshotBuilder<Mode>,
            Box<SnapshotHint>,
        )
            -> KernelResult<delta_kernel::snapshot::SnapshotBuilder<Mode>>,
    ) -> delta_kernel::Result<SnapshotRef> {
        let BuildOptions {
            version,
            correlation_id,
            incremental_replay,
            log_tail,
            max_catalog_version,
            snapshot_hint,
        } = options;
        builder = builder.with_incremental_crc_replay(incremental_replay);
        if let Some(correlation_id) = correlation_id {
            builder = builder.with_correlation_id(correlation_id);
        }
        if let Some(version) = version {
            builder = builder.at_version(version);
        }
        if !log_tail.is_empty() {
            builder = builder.with_log_tail(log_tail);
        }
        if let Some(max_catalog_version) = max_catalog_version {
            builder = builder.with_max_catalog_version(max_catalog_version);
        }
        if let Some(snapshot_hint) = snapshot_hint {
            builder = apply_snapshot_hint(builder, snapshot_hint)?;
        }
        builder.build(engine)
    }

    let options = BuildOptions {
        version,
        correlation_id,
        incremental_replay,
        log_tail,
        max_catalog_version,
        snapshot_hint,
    };
    let snapshot = match source {
        FfiSnapshotBuilderSource::TableRoot(url) => {
            let mut builder = Snapshot::builder_for(url);
            if let Some(batch_size) = checkpoint_search_batch_size {
                builder = builder.with_checkpoint_search_batch_size(batch_size);
            }
            build(builder, engine.as_ref(), options, |builder, hint| {
                Ok(builder.with_snapshot_hint(hint))
            })
        }
        FfiSnapshotBuilderSource::ExistingSnapshot(snapshot) => build(
            Snapshot::builder_from(snapshot),
            engine.as_ref(),
            options,
            |_, _| {
                // The public API rejects this combination; retain the invariant here for
                // internal construction paths.
                Err(hint::invalid(
                    "A snapshot hint cannot be used with Snapshot::builder_from",
                ))
            },
        ),
    }?;
    Ok(snapshot.into())
}

#[cfg(test)]
mod tests {
    use std::ffi::c_char;

    use delta_kernel::engine::CountingEngine;
    use delta_kernel::engine::sync::SyncEngine;
    use delta_kernel::metrics::MetricEvent;
    use rstest::rstest;
    use test_utils::table_builder::{LogState, TestTableBuilder};
    use test_utils::{CapturingReporter, TestAction, actions_to_string};

    use super::*;
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_with_message, error_only_engine_handle,
        install_thread_local_metrics_reporter, ok_or_panic, recover_error, setup_snapshot,
    };
    use crate::{engine_to_handle, free_engine, free_snapshot, kernel_string_slice};

    #[rstest]
    fn correlation_id_setter_copies_input_and_consumes_builder_on_error(
        #[values(false, true)] fail: bool,
        #[values(std::ptr::null(), b"\xff".as_ptr().cast())] correlation_id_ptr: *const c_char,
    ) {
        let engine = error_only_engine_handle();
        let table_root = "memory:///table/";
        let engine_owner = unsafe { engine.clone_as_arc() };
        let baseline = Arc::strong_count(&engine_owner);
        let builder = unsafe {
            ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ))
        };
        assert_eq!(Arc::strong_count(&engine_owner), baseline + 1);
        let mut id = String::from("request-1");
        let builder = unsafe {
            ok_or_panic(snapshot_builder_with_correlation_id(
                builder,
                kernel_string_slice!(id),
            ))
        };
        id.clear();
        assert_eq!(
            unsafe { builder.as_ref() }.correlation_id.as_deref(),
            Some("request-1")
        );
        id.push_str("request-2");
        let builder = unsafe {
            ok_or_panic(snapshot_builder_with_correlation_id(
                builder,
                kernel_string_slice!(id),
            ))
        };
        drop(id);
        assert_eq!(
            unsafe { builder.as_ref() }.correlation_id.as_deref(),
            Some("request-2")
        );
        let id = KernelStringSlice {
            ptr: correlation_id_ptr,
            len: usize::from(fail),
        };
        let result = unsafe { snapshot_builder_with_correlation_id(builder, id) };
        if fail {
            let expected = if correlation_id_ptr.is_null() {
                FFIKernelError::GenericError
            } else {
                FFIKernelError::Utf8Error
            };
            assert_extern_result_error_with_message(result, expected, None);
        } else {
            let builder = ok_or_panic(result);
            assert!(unsafe { builder.as_ref() }.correlation_id.is_none());
            unsafe { free_snapshot_builder(builder) };
        }
        assert_eq!(Arc::strong_count(&engine_owner), baseline);
        unsafe { free_engine(engine) };
    }

    #[rstest]
    #[case::positive(7, None)]
    #[case::zero(0, Some("Unsupported: checkpoint search batch size must be > 0"))]
    fn checkpoint_search_batch_size_setter_validates_and_consumes_builder(
        #[case] batch_size: u64,
        #[case] expected_error: Option<&str>,
    ) {
        // GIVEN a builder, which holds one reference to the engine
        let engine = error_only_engine_handle();
        let table_root = "memory:///table/";
        let engine_owner = unsafe { engine.clone_as_arc() };
        let baseline = Arc::strong_count(&engine_owner);
        let builder = unsafe {
            ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ))
        };

        // WHEN the setter consumes it
        let result =
            unsafe { snapshot_builder_with_checkpoint_search_batch_size(builder, batch_size) };

        // THEN a valid size is stored and an invalid size drops the builder; either way, once the
        // builder is gone its engine reference is released
        match expected_error {
            Some(message) => assert_extern_result_error_with_message(
                result,
                FFIKernelError::UnsupportedError,
                Some(message),
            ),
            None => {
                let builder = ok_or_panic(result);
                assert_eq!(
                    unsafe { builder.as_ref() }.checkpoint_search_batch_size,
                    NonZeroU64::new(batch_size)
                );
                unsafe { free_snapshot_builder(builder) };
            }
        }
        assert_eq!(Arc::strong_count(&engine_owner), baseline);
        unsafe { free_engine(engine) };
    }

    // The `_last_checkpoint` hint names v10, newer than the v5 target, so the build searches
    // backward for the v2 checkpoint: one listing window at the default size, one per version from
    // v5 down to v2 at size 1.
    // DO NOT ADD NEW `unsafe` HERE (unsafe not already run by a Miri test): Miri never runs this
    // test, so unsafe unique to it goes unchecked for undefined behavior.
    #[cfg_attr(
        miri,
        ignore = "writes checkpoint parquet; minutes under Miri. FFI coverage kept in \
                  checkpoint_search_batch_size_setter_validates_and_consumes_builder and \
                  snapshot_builder_correlation_id_reaches_metrics"
    )]
    #[test]
    fn snapshot_builder_build_forwards_checkpoint_search_batch_size() {
        // GIVEN commits v0..=v12 with checkpoints at v2 and v10, built through the FFI builder
        // with an optional search window and counted storage operations
        let table = TestTableBuilder::new()
            .with_log_state(LogState::with_latest_version(12).with_checkpoint_at([2, 10]))
            .build()
            .unwrap();
        let table_root = table.table_root().to_string();
        let build = |batch_size: Option<u64>| {
            let counting = Arc::new(CountingEngine::new(Arc::new(SyncEngine::new_with_store(
                table.store().clone(),
            ))));
            let engine = engine_to_handle(counting.clone(), TEST_ERROR_ALLOCATORS);
            let mut builder = unsafe {
                ok_or_panic(get_snapshot_builder(
                    kernel_string_slice!(table_root),
                    engine.shallow_copy(),
                ))
            };
            builder = unsafe { snapshot_builder_with_version(builder, 5) };
            if let Some(batch_size) = batch_size {
                builder = ok_or_panic(unsafe {
                    snapshot_builder_with_checkpoint_search_batch_size(builder, batch_size)
                });
            }
            let snapshot = ok_or_panic(unsafe { snapshot_builder_build(builder) });
            let checkpoint_version = unsafe { snapshot.as_ref() }
                .log_segment()
                .checkpoint_version;
            unsafe {
                free_snapshot(snapshot);
                free_engine(engine);
            }
            (checkpoint_version, counting.storage.op_count())
        };

        // WHEN building v5 with the default window and with a window of 1
        let (default_checkpoint, default_storage_ops) = build(None);
        let (small_checkpoint, small_storage_ops) = build(Some(1));

        // THEN both use the v2 checkpoint, and the window of 1 costs three more listings
        assert_eq!(default_checkpoint, Some(2));
        assert_eq!(small_checkpoint, Some(2));
        assert_eq!(small_storage_ops, default_storage_ops + 3);
    }

    // The builder-source check runs before the zero check, so a zero size on a
    // get_snapshot_builder_from builder still reports the builder-source error.
    #[rstest]
    #[case::nonzero(10)]
    #[case::zero(0)]
    #[tokio::test]
    async fn checkpoint_search_batch_size_rejects_incremental_builder(#[case] batch_size: u64) {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe {
            ok_or_panic(get_snapshot_builder_from(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
            ))
        };
        let result =
            unsafe { snapshot_builder_with_checkpoint_search_batch_size(builder, batch_size) };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::UnsupportedError,
            Some(
                "Unsupported: A checkpoint search batch size cannot be used with \
                 get_snapshot_builder_from",
            ),
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[tokio::test]
    async fn snapshot_builder_correlation_id_reaches_metrics(
        #[values(false, true)] incremental: bool,
        #[values(false, true)] fail: bool,
    ) {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let table_root = "memory:///";
        let builder = unsafe {
            ok_or_panic(if incremental {
                get_snapshot_builder_from(snapshot.shallow_copy(), engine.shallow_copy())
            } else {
                get_snapshot_builder(kernel_string_slice!(table_root), engine.shallow_copy())
            })
        };
        let id = String::from("snapshot-request");
        let builder = unsafe {
            ok_or_panic(snapshot_builder_with_correlation_id(
                builder,
                kernel_string_slice!(id),
            ))
        };
        drop(id);
        let builder = if fail {
            unsafe { snapshot_builder_with_version(builder, 99) }
        } else {
            builder
        };
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        match unsafe { snapshot_builder_build(builder) } {
            ExternResult::Ok(snapshot) => {
                unsafe { free_snapshot(snapshot) };
                assert!(!fail);
            }
            ExternResult::Err(error) => {
                unsafe { recover_error(error) };
                assert!(fail);
            }
        }
        let mut completions = 0;
        for event in reporter.events() {
            let correlation_id = match event {
                MetricEvent::SnapshotBuildSuccess(event) => {
                    completions += 1;
                    assert!(!fail);
                    event.ctx.correlation_id
                }
                MetricEvent::SnapshotBuildFailure(event) => {
                    completions += 1;
                    assert!(fail);
                    event.ctx.correlation_id
                }
                MetricEvent::LogSegmentLoadSuccess(event) => event.ctx.correlation_id,
                MetricEvent::LogSegmentLoadFailure(event) => event.ctx.correlation_id,
                MetricEvent::ProtocolMetadataLoadSuccess(event) => event.ctx.correlation_id,
                MetricEvent::ProtocolMetadataLoadFailure(event) => event.ctx.correlation_id,
                _ => continue,
            };
            assert_eq!(correlation_id.as_deref(), Some("snapshot-request"));
        }
        assert_eq!(completions, 1);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }
}
