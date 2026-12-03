//! A [`StorageHandler`] implementation backed by a [`PlanExecutor`].

use std::sync::Arc;

use bytes::Bytes;
use derive_more::Constructor;
use itertools::Itertools as _;
use url::Url;

use crate::plans::{IoOperation, Operation, PlanExecutor, PlanResult};
use crate::{
    FileMeta, FileSlice, KernelError, KernelResult, KernelResultIterator, StorageHandler,
    keep_listing,
};

/// A [`StorageHandler`] that delegates to a [`PlanExecutor`].
#[derive(Constructor)]
pub struct PlanBasedStorageHandler {
    executor: Arc<dyn PlanExecutor>,
}

impl PlanBasedStorageHandler {
    fn execute_io(&self, op: IoOperation) -> KernelResult<PlanResult> {
        self.executor.execute_op(Operation::IoOperation(op))
    }

    fn list(
        &self,
        op: IoOperation,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        // `end` is in the plan so conforming executors can stop early. Keep the local
        // predicate so older executors that ignore the field still honor the bound.
        let end = end.cloned();
        let iter = self
            .execute_io(op)?
            .into_file_meta()?
            .take_while(move |item| keep_listing(item, end.as_ref()));
        Ok(Box::new(iter))
    }
}

impl StorageHandler for PlanBasedStorageHandler {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.list(IoOperation::file_listing(path.clone(), end.cloned()), end)
    }

    fn list_from_checked(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.list(
            IoOperation::file_listing_checked(path.clone(), end.cloned()),
            end,
        )
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        self.execute_io(IoOperation::read_bytes(files))?
            .into_bytes()
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.execute_io(IoOperation::atomic_copy(src.clone(), dest.clone()))?
            .into_unit()
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.execute_io(IoOperation::write_bytes(path.clone(), data, overwrite))?
            .into_unit()
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.execute_io(IoOperation::head_file(path.clone()))?
            .into_file_meta()?
            .exactly_one()
            .map_err(|e| KernelError::generic(format!("Expected exactly one file meta: {e}")))?
    }

    fn delete(&self, _path: &Url) -> KernelResult<()> {
        // TODO(#2820): implement here once supported as IoOperation.
        // Intentionally do not use a fallback because we expect this SHOULD be implemented via
        // plan-execution.
        Err(KernelError::unsupported(
            "PlanBasedStorageHandler does not yet implement delete",
        ))
    }
}

#[cfg(test)]
mod tests {
    // TODO(#2618): Refactor and share a test suite with sync engine tests.

    use std::fs::File;
    use std::io::Write as _;
    use std::sync::{Arc, Mutex};

    use itertools::Itertools as _;
    use tempfile::tempdir;
    use url::Url;

    use super::PlanBasedStorageHandler;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::plans::{IoOperation, Operation, PlanExecutor, PlanResult};
    use crate::{KernelError, KernelResult, StorageHandler as _};

    fn make_handler() -> PlanBasedStorageHandler {
        PlanBasedStorageHandler::new(Arc::new(SyncPlanExecutor::default()))
    }

    /// Records the `require_directory` flag of each listing operation and lists nothing.
    #[derive(Default)]
    struct RecordingExecutor {
        listings: Mutex<Vec<bool>>,
    }

    impl PlanExecutor for RecordingExecutor {
        fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
            let Operation::IoOperation(IoOperation::FileListing {
                require_directory, ..
            }) = op
            else {
                panic!("expected a FileListing, got {op:?}");
            };
            self.listings.lock().unwrap().push(require_directory);
            Ok(PlanResult::FileMeta(Box::new(std::iter::empty())))
        }
    }

    #[rstest::rstest]
    #[case::unchecked(false)]
    #[case::checked(true)]
    fn test_listing_sends_require_directory(#[case] require_directory: bool) {
        let executor = Arc::new(RecordingExecutor::default());
        let storage = PlanBasedStorageHandler::new(executor.clone());
        let dir = Url::parse("memory:///table/_delta_log/").unwrap();
        let listing = if require_directory {
            storage.list_from_checked(&dir, None)
        } else {
            storage.list_from(&dir, None)
        };
        let files: Vec<_> = listing.unwrap().try_collect().unwrap();
        assert!(files.is_empty());
        assert_eq!(*executor.listings.lock().unwrap(), vec![require_directory]);
    }

    #[test]
    fn test_list_from() {
        let tmp = tempdir().unwrap();
        for i in 0..3 {
            let path = tmp.path().join(format!("{i:020}.json"));
            let mut f = File::create(&path).unwrap();
            writeln!(f, "null").unwrap();
        }

        let storage = make_handler();

        // Listing from a file URL is exclusive of the offset itself, so listing from index 1
        // returns only index 2.
        let from = Url::from_file_path(tmp.path().join("00000000000000000001.json")).unwrap();
        let files: Vec<_> = storage
            .list_from(&from, None)
            .unwrap()
            .try_collect()
            .unwrap();
        assert_eq!(files.len(), 1);
        let expected = Url::from_file_path(tmp.path().join("00000000000000000002.json")).unwrap();
        assert_eq!(files[0].location, expected);

        // Listing the directory returns all 3 files.
        let dir = Url::from_directory_path(tmp.path()).unwrap();
        let all: Vec<_> = storage
            .list_from(&dir, None)
            .unwrap()
            .try_collect()
            .unwrap();
        assert_eq!(all.len(), 3);

        // Exclusive end equal to the middle file drops that file and everything after it.
        let end = Url::from_file_path(tmp.path().join("00000000000000000001.json")).unwrap();
        let bounded: Vec<_> = storage
            .list_from(&dir, Some(&end))
            .unwrap()
            .try_collect()
            .unwrap();
        assert_eq!(bounded.len(), 1);
        let expected = Url::from_file_path(tmp.path().join("00000000000000000000.json")).unwrap();
        assert_eq!(bounded[0].location, expected);
    }

    #[test]
    fn test_put_then_read_round_trip() {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("blob.bin");
        let url = Url::from_file_path(&path).unwrap();

        let storage = make_handler();

        storage
            .put(&url, bytes::Bytes::from_static(b"hello"), false)
            .unwrap();

        let files = vec![(url.clone(), None)];
        let bytes: Vec<_> = storage.read_files(files).unwrap().try_collect().unwrap();
        assert_eq!(bytes.len(), 1);
        assert_eq!(bytes[0].as_ref(), b"hello");
    }

    #[test]
    fn test_put_without_overwrite() {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("blob.bin");
        let url = Url::from_file_path(&path).unwrap();

        let storage = make_handler();

        storage
            .put(&url, bytes::Bytes::from_static(b"first"), false)
            .unwrap();
        let err = storage
            .put(&url, bytes::Bytes::from_static(b"second"), false)
            .unwrap_err();
        assert!(matches!(err, KernelError::FileAlreadyExists(_)));

        // With `overwrite = true`, the second write succeeds.
        storage
            .put(&url, bytes::Bytes::from_static(b"second"), true)
            .unwrap();
    }

    #[test]
    fn test_head() {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("file.json");
        std::fs::write(&path, b"hello").unwrap();
        let url = Url::from_file_path(&path).unwrap();

        let meta = make_handler().head(&url).unwrap();
        assert_eq!(meta.location, url);
        assert_eq!(meta.size, 5);

        // Errors on missing file
        let url = Url::from_file_path(tmp.path().join("missing.json")).unwrap();
        let err = make_handler().head(&url).unwrap_err();
        assert!(matches!(err, KernelError::FileNotFound(_)));
    }
}
