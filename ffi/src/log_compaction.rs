//! FFI entry point for minor log compaction.

use delta_kernel::Version;

use crate::error::{ExternResult, IntoExternResult as _};
use crate::handle::Handle;
use crate::log_path::FfiLogPath;
use crate::panic::catch_panic;
use crate::{NullableCvoid, SharedExternEngine, SharedSnapshot};

/// Receives the metadata of a written compaction file. The record and its `location` are valid
/// only until the callback returns.
pub type LogCompactionVisitor = extern "C" fn(context: NullableCvoid, file: *const FfiLogPath);

/// Writes the minor log compaction `{start_version}.{end_version}.compacted.json` and calls
/// `visitor` once with the metadata of the written file. Mirrors
/// [`delta_kernel::Snapshot::compact_log`], which states the rules and errors for the version
/// window. In FFI terms:
///
/// - `start_version < end_version <= version(snapshot)`, and `start_version` is after the
///   snapshot's latest checkpoint, if it has one.
/// - Commits in the window must be published. For a catalog-managed table, call
///   `snapshot_publish_with_committer` first and pass the snapshot it returns, not the original
///   handle.
/// - `snapshot` must be built as latest: build it without `snapshot_builder_with_version`, or, for
///   a catalog-managed table, pin it to the version passed to
///   `snapshot_builder_with_max_catalog_version`.
/// - `engine` must have a plan executor, so create it with `get_plan_based_engine`.
///
/// The write fails with `FileAlreadyExists` if the destination file exists. A failure does not
/// invoke the callback. Returns true after the callback. `context` is passed unchanged and may be
/// null.
///
/// # Safety
///
/// `snapshot` and `engine` are borrowed handles and must be valid for the call. `visitor` must be
/// non-null. The callback must not consume either handle, retain the record or `location`, or
/// unwind across the FFI boundary.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_compact_log(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    start_version: Version,
    end_version: Version,
    context: NullableCvoid,
    visitor: LogCompactionVisitor,
) -> ExternResult<bool> {
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        let engine = unsafe { engine.as_ref() };
        snapshot
            .compact_log(engine.engine().as_ref(), start_version, end_version)
            .map(|file_meta| {
                visitor(context, &FfiLogPath::from_file_meta(&file_meta));
                true
            })
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

#[cfg(test)]
mod tests {
    use std::ptr::NonNull;
    use std::sync::Arc;

    use delta_kernel::Snapshot;
    use delta_kernel::engine::sync::SyncEngine;
    use delta_kernel::object_store::ObjectStoreExt as _;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::object_store::path::Path;
    use test_utils::{TestAction, actions_to_string, add_commit};

    use super::*;
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains, ok_or_panic,
    };
    use crate::{TryFromStringSlice as _, engine_to_handle, free_engine, free_snapshot};

    #[derive(Default)]
    struct Captured {
        visits: usize,
        file: Option<(String, i64, u64)>,
    }

    extern "C" fn capture(context: NullableCvoid, file: *const FfiLogPath) {
        let captured = unsafe { &mut *context.unwrap().as_ptr().cast::<Captured>() };
        let file = unsafe { &*file };
        captured.visits += 1;
        let location = unsafe { String::try_from_slice(file.location()) }.unwrap();
        captured.file = Some((location, file.last_modified(), file.size()));
    }

    #[tokio::test]
    async fn writes_compaction_file_and_reports_its_metadata() {
        // GIVEN: an in-memory table with commits 0 through 3 and borrowed handles
        let table_root = "memory:///";
        let store = Arc::new(InMemory::new());
        add_commit(
            table_root,
            store.as_ref(),
            0,
            actions_to_string(vec![TestAction::Metadata]),
        )
        .await
        .unwrap();
        for version in 1..=3 {
            let add = TestAction::Add(format!("file{version}.parquet"));
            add_commit(
                table_root,
                store.as_ref(),
                version,
                actions_to_string(vec![add]),
            )
            .await
            .unwrap();
        }
        let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
        let snapshot = Snapshot::builder_for(table_root)
            .build(engine.as_ref())
            .unwrap();
        let snapshot: Handle<SharedSnapshot> = snapshot.into();
        let engine = engine_to_handle(engine, TEST_ERROR_ALLOCATORS);
        let mut captured = Captured::default();

        // WHEN: versions 1 to 3 are compacted
        let result = unsafe {
            snapshot_compact_log(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                1,
                3,
                Some(NonNull::from(&mut captured).cast()),
                capture,
            )
        };

        // THEN: the visitor ran once with the metadata of the file that exists in the log
        assert!(ok_or_panic(result));
        assert_eq!(captured.visits, 1);
        let (location, last_modified, size) = captured.file.take().unwrap();
        assert!(
            location
                .ends_with("_delta_log/00000000000000000001.00000000000000000003.compacted.json"),
            "{location}"
        );
        let compacted = url::Url::parse(&location).unwrap();
        let path = Path::from_url_path(compacted.path()).unwrap();
        let stored = store.head(&path).await.unwrap();
        assert_eq!(last_modified, stored.last_modified.timestamp_millis());
        assert_eq!(size, stored.size);

        // WHEN: the same window is compacted again
        let mut again = Captured::default();
        let result = unsafe {
            snapshot_compact_log(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                1,
                3,
                Some(NonNull::from(&mut again).cast()),
                capture,
            )
        };

        // THEN: the call fails because the file exists, the visitor does not run, and the
        // handles stay valid
        assert_extern_result_error_contains(
            result,
            FFIKernelError::FileAlreadyExists,
            "already exists",
        );
        assert_eq!(again.visits, 0);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }
}
