#[cfg(feature = "declarative-plans")]
use std::collections::HashSet;
use std::sync::Arc;
#[cfg(feature = "declarative-plans")]
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use derive_more::Constructor;
use futures::future::ready;
use futures::{StreamExt as _, TryStreamExt as _};
use url::Url;

use super::{put_bytes, resolve_scope};
use crate::object_store::path::Path;
use crate::object_store::{DynObjectStore, ObjectStoreExt as _};
#[cfg(feature = "declarative-plans")]
use crate::path_encoding::uri_encode_path;
use crate::{
    FileMeta, FileSlice, KernelError, KernelResult, KernelResultIterator, StorageHandler,
    keep_listing,
};

#[cfg(feature = "declarative-plans")]
#[derive(Debug, Clone)]
pub(crate) struct SyncListEntry {
    pub(crate) meta: FileMeta,
    pub(crate) is_dir: bool,
}

#[derive(Constructor)]
pub(crate) struct SyncStorageHandler {
    store: Option<Arc<DynObjectStore>>,
}

impl SyncStorageHandler {
    #[cfg(feature = "declarative-plans")]
    /// Recursively lists files and backend-reported directory entries beneath a directory URL.
    ///
    /// Directories have zero size. Local directory entries carry their filesystem mtime; common
    /// prefixes from stores without directory metadata use `i64::MAX`, making them ineligible for
    /// mtime-based deletion. Zero-byte objects are kept as files. This executor materializes the
    /// listing in memory.
    pub(crate) fn list_entries_recursive(&self, path: &Url) -> KernelResult<Vec<SyncListEntry>> {
        if !path.path().ends_with('/') {
            return Err(KernelError::generic(
                "directory-aware listing requires a directory URL ending in `/`",
            ));
        }
        let (store, base_url, offset) = resolve_scope(self.store.as_ref(), path)?;
        let mut pending = vec![offset];
        let mut seen_directories = HashSet::new();
        let mut entries = Vec::new();

        while let Some(prefix) = pending.pop() {
            let listed = futures::executor::block_on(store.list_with_delimiter(Some(&prefix)))?;
            for common_prefix in listed.common_prefixes {
                let location = directory_url(&base_url, &common_prefix)?;
                let last_modified = if self.store.is_none() {
                    let local_path = location.to_file_path().map_err(|()| {
                        KernelError::generic(format!("Invalid local directory URL: {location}"))
                    })?;
                    let name = local_path.file_name().ok_or_else(|| {
                        KernelError::generic(format!("Invalid local directory URL: {location}"))
                    })?;
                    let parent = local_path.parent().ok_or_else(|| {
                        KernelError::generic(format!("Invalid local directory URL: {location}"))
                    })?;
                    let local_path = parent.join(name);
                    let metadata = match std::fs::symlink_metadata(&local_path) {
                        Ok(metadata) => metadata,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(error) => return Err(error.into()),
                    };
                    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
                        continue;
                    }
                    let modified = metadata
                        .modified()?
                        .duration_since(UNIX_EPOCH)
                        .map_err(|_| KernelError::generic("Directory mtime predates Unix epoch"))?;
                    i64::try_from(modified.as_millis())
                        .map_err(|_| KernelError::generic("Directory mtime exceeds LONG range"))?
                } else {
                    i64::MAX
                };
                if seen_directories.insert(location.clone()) {
                    entries.push(SyncListEntry {
                        meta: FileMeta::new(location, last_modified, 0),
                        is_dir: true,
                    });
                }
                pending.push(common_prefix);
            }
            for object in listed.objects {
                let location = append_encoded_path(&base_url, object.location.as_ref())?;
                entries.push(SyncListEntry {
                    meta: FileMeta::new(
                        location,
                        object.last_modified.timestamp_millis(),
                        object.size,
                    ),
                    is_dir: false,
                });
            }
        }

        entries.sort_unstable_by(|left, right| left.meta.location.cmp(&right.meta.location));
        Ok(entries)
    }

    /// The backing store, or `None` for the per-URL [`LocalFileSystem`] fallback.
    ///
    /// [`LocalFileSystem`]: crate::object_store::local::LocalFileSystem
    #[cfg(feature = "declarative-plans")]
    pub(super) fn store(&self) -> Option<&Arc<DynObjectStore>> {
        self.store.as_ref()
    }
}

#[cfg(feature = "declarative-plans")]
fn directory_url(base_url: &Url, path: &Path) -> KernelResult<Url> {
    let path = path.as_ref().trim_end_matches('/');
    if path.is_empty() {
        return Err(KernelError::generic(
            "directory listing returned the base directory",
        ));
    }
    append_encoded_path(base_url, &format!("{path}/"))
}

#[cfg(feature = "declarative-plans")]
fn append_encoded_path(base_url: &Url, path: &str) -> KernelResult<Url> {
    let encoded = uri_encode_path(path);
    // Joining would interpret a scheme-like first segment as a new URL.
    Url::parse(&format!("{base_url}{encoded}"))
        .map_err(|error| KernelError::generic(error.to_string()))
}

// This handler collects eagerly under `block_on`, so it cannot interrupt that I/O after it starts.
// It relies on the default `*_with_cancellation` methods to check before delegation and before
// pulling the resulting in-memory iterator.
impl StorageHandler for SyncStorageHandler {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        let (store, base_url, offset) = resolve_scope(self.store.as_ref(), path)?;

        // For directory URLs, prefix == offset and the offset acts as a lower bound that still
        // includes everything underneath (since `dir/a` > `dir` lexicographically). For file
        // URLs, the prefix is the parent directory and the offset filters out files at-or-below.
        let prefix = if path.path().ends_with('/') {
            offset.clone()
        } else {
            let mut parts: Vec<_> = offset.parts().collect();
            parts.pop();
            Path::from_iter(parts)
        };

        // LocalFileSystem and InMemory do not return sorted listings. Convert to FileMeta, drop
        // entries at or after `end`, then sort so protocol subdirs are not part of the sort.
        let metas = store.list_with_offset(Some(&prefix), &offset);
        let metas = metas.map(move |meta| {
            let meta = meta?;
            let location = base_url
                .join(meta.location.as_ref())
                .map_err(|e| KernelError::generic(format!("Failed to construct URL: {e}")))?;
            Ok(FileMeta {
                location,
                last_modified: meta.last_modified.timestamp_millis(),
                size: meta.size,
            })
        });
        let mut items: Vec<FileMeta> = futures::executor::block_on(
            metas
                .filter(move |item| ready(keep_listing(item, end)))
                .try_collect(),
        )?;
        items.sort_unstable();
        Ok(Box::new(items.into_iter().map(Ok)))
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        let store = self.store.clone();
        let results: Vec<KernelResult<Bytes>> = files
            .into_iter()
            .map(|(url, _range_opt)| {
                let (s, _, path) = resolve_scope(store.as_ref(), &url)?;
                let get_result = futures::executor::block_on(s.get(&path))?;
                Ok(futures::executor::block_on(get_result.bytes())?)
            })
            .collect();
        Ok(Box::new(results.into_iter()))
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        put_bytes(self.store.as_ref(), path, data, overwrite)
    }

    fn copy_atomic(&self, _src: &Url, _dest: &Url) -> KernelResult<()> {
        unimplemented!("SyncStorageHandler does not implement copy");
    }

    fn head(&self, url: &Url) -> KernelResult<FileMeta> {
        let (store, _, path) = resolve_scope(self.store.as_ref(), url)?;
        let meta = futures::executor::block_on(store.head(&path))?;
        Ok(FileMeta {
            location: url.clone(),
            last_modified: meta.last_modified.timestamp_millis(),
            size: meta.size,
        })
    }

    fn delete(&self, url: &Url) -> KernelResult<()> {
        let (store, _, path) = resolve_scope(self.store.as_ref(), url)?;
        match futures::executor::block_on(store.delete(&path)) {
            Ok(()) => Ok(()),
            Err(crate::object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::Write;
    use std::time::Duration;

    use bytes::{BufMut, BytesMut};
    use itertools::Itertools;
    use url::Url;

    use super::SyncStorageHandler;
    use crate::object_store::ObjectStoreExt as _;
    use crate::object_store::memory::InMemory;
    use crate::utils::current_time_duration;
    use crate::{KernelError, StorageHandler};

    /// generate json filenames that follow the spec (numbered padded to 20 chars)
    fn get_json_filename(index: usize) -> String {
        format!("{index:020}.json")
    }

    #[test]
    fn test_file_meta_is_correct() -> Result<(), Box<dyn std::error::Error>> {
        let storage = SyncStorageHandler::new(None);
        let tmp_dir = tempfile::tempdir().unwrap();

        let begin_time = current_time_duration()?;

        let path = tmp_dir.path().join(get_json_filename(1));
        let mut f = File::create(path)?;
        writeln!(f, "null")?;
        f.flush()?;

        let url_path = tmp_dir.path().join(get_json_filename(0));
        let url = Url::from_file_path(url_path).unwrap();
        let files: Vec<_> = storage.list_from(&url, None)?.try_collect()?;

        assert!(!files.is_empty());
        for meta in files.iter() {
            let meta_time = Duration::from_millis(meta.last_modified.try_into()?);
            assert!(meta_time.abs_diff(begin_time) < Duration::from_secs(10));
        }
        Ok(())
    }

    #[test]
    fn test_list_from() -> Result<(), Box<dyn std::error::Error>> {
        let storage = SyncStorageHandler::new(None);
        let tmp_dir = tempfile::tempdir().unwrap();
        let mut expected = vec![];
        for i in 0..3 {
            let path = tmp_dir.path().join(get_json_filename(i));
            expected.push(path.clone());
            let mut f = File::create(path)?;
            writeln!(f, "null")?;
        }
        let url_path = tmp_dir.path().join(get_json_filename(1));
        let url = Url::from_file_path(url_path).unwrap();
        let list = storage.list_from(&url, None)?;
        let mut file_count = 0;
        for (i, file) in list.enumerate() {
            // i+1 in index because we started at 0001 in the listing
            assert_eq!(
                file?.location.to_file_path().unwrap().to_str().unwrap(),
                expected[i + 2].to_str().unwrap()
            );
            file_count += 1;
        }
        assert_eq!(file_count, 1);

        // Listing a directory URL: the URL must end with `/` so list_from recognizes it as a
        // directory rather than as a file whose parent should be listed.
        let url = Url::from_directory_path(tmp_dir.path()).unwrap();
        let list = storage.list_from(&url, None)?;
        file_count = list.count();
        assert_eq!(file_count, 3);

        let url_path = tmp_dir.path().join(format!("{:020}", 1));
        let url = Url::from_file_path(url_path).unwrap();
        let list = storage.list_from(&url, None)?;
        file_count = list.count();
        assert_eq!(file_count, 2);
        Ok(())
    }

    #[test]
    fn test_read_files() -> Result<(), Box<dyn std::error::Error>> {
        let storage = SyncStorageHandler::new(None);
        let tmp_dir = tempfile::tempdir().unwrap();
        let path = tmp_dir.path().join(get_json_filename(1));
        let mut f = File::create(path.clone())?;
        writeln!(f, "null")?;
        let url = Url::from_file_path(path).unwrap();
        let file_slice = (url.clone(), None);
        let read = storage.read_files(vec![file_slice])?;
        let mut file_count = 0;
        let mut buf = BytesMut::with_capacity(16);
        buf.put(&b"null\n"[..]);
        let a = buf.split();
        for result in read {
            let result = result?;
            assert_eq!(result, a);
            file_count += 1;
        }
        assert_eq!(file_count, 1);
        Ok(())
    }

    /// `list_from` against an [`ObjectStore`] must walk subdirectories, matching the local FS
    /// implementation that uses `read_dir` recursively.
    #[tokio::test]
    async fn list_from_store_is_recursive() {
        let store = std::sync::Arc::new(InMemory::new());
        store
            .put(
                &crate::object_store::path::Path::from("a/file1.json"),
                bytes::Bytes::from("x").into(),
            )
            .await
            .unwrap();
        store
            .put(
                &crate::object_store::path::Path::from("a/sub/file2.json"),
                bytes::Bytes::from("y").into(),
            )
            .await
            .unwrap();

        let storage = SyncStorageHandler::new(Some(store));
        let url = Url::parse("memory:///a/").unwrap();
        let listed: Vec<_> = storage
            .list_from(&url, None)
            .unwrap()
            .map(Result::unwrap)
            .collect();

        let names: Vec<_> = listed
            .iter()
            .map(|f| f.location.path().to_string())
            .collect();
        assert_eq!(names, vec!["/a/file1.json", "/a/sub/file2.json"]);
    }

    #[test]
    fn head_local_returns_metadata() {
        let storage = SyncStorageHandler::new(None);
        let tmp_dir = tempfile::tempdir().unwrap();
        let path = tmp_dir.path().join("file.json");
        std::fs::write(&path, b"hello").unwrap();
        let url = Url::from_file_path(&path).unwrap();

        let meta = storage.head(&url).unwrap();
        assert_eq!(meta.location, url);
        assert_eq!(meta.size, 5);
    }

    #[test]
    fn head_local_missing_file_errors() {
        let storage = SyncStorageHandler::new(None);
        let tmp_dir = tempfile::tempdir().unwrap();
        let url = Url::from_file_path(tmp_dir.path().join("missing.json")).unwrap();
        assert!(matches!(
            storage.head(&url).unwrap_err(),
            KernelError::FileNotFound(_)
        ));
    }

    #[tokio::test]
    async fn head_store_returns_metadata() {
        let store = std::sync::Arc::new(InMemory::new());
        let path = crate::object_store::path::Path::from("file.json");
        store
            .put(&path, bytes::Bytes::from("hello").into())
            .await
            .unwrap();

        let storage = SyncStorageHandler::new(Some(store));
        let url = Url::parse("memory:///file.json").unwrap();
        let meta = storage.head(&url).unwrap();
        assert_eq!(meta.location, url);
        assert_eq!(meta.size, 5);
    }

    #[tokio::test]
    async fn put_store_creates_and_blocks_overwrite() {
        let store = std::sync::Arc::new(InMemory::new());
        let storage = SyncStorageHandler::new(Some(store.clone()));
        let url = Url::parse("memory:///file.json").unwrap();

        storage
            .put(&url, bytes::Bytes::from("first"), false)
            .unwrap();
        let path = crate::object_store::path::Path::from("file.json");
        let bytes = futures::executor::block_on(async {
            store.get(&path).await.unwrap().bytes().await.unwrap()
        });
        assert_eq!(bytes.as_ref(), b"first");

        // Without overwrite, a second put must fail with FileAlreadyExists.
        let err = storage
            .put(&url, bytes::Bytes::from("second"), false)
            .unwrap_err();
        assert!(matches!(err, KernelError::FileAlreadyExists(_)));

        // With overwrite, it should succeed.
        storage
            .put(&url, bytes::Bytes::from("third"), true)
            .unwrap();
        let bytes = futures::executor::block_on(async {
            store.get(&path).await.unwrap().bytes().await.unwrap()
        });
        assert_eq!(bytes.as_ref(), b"third");
    }

    // TODO(#2872): add a double-delete test to exercise idempotency on the in-memory store.
    #[tokio::test]
    async fn delete_store_removes_file() {
        let store = std::sync::Arc::new(InMemory::new());
        let storage = SyncStorageHandler::new(Some(store));
        let url = Url::parse("memory:///file.json").unwrap();

        storage
            .put(&url, bytes::Bytes::from("hello"), false)
            .unwrap();
        storage.delete(&url).unwrap();

        assert!(matches!(
            storage.head(&url).unwrap_err(),
            KernelError::FileNotFound(_)
        ));
    }

    #[tokio::test]
    async fn delete_missing_is_ok() {
        let store = std::sync::Arc::new(InMemory::new());
        let storage = SyncStorageHandler::new(Some(store));
        let url = Url::parse("memory:///missing.json").unwrap();

        assert!(matches!(
            storage.head(&url).unwrap_err(),
            KernelError::FileNotFound(_)
        ));
        storage.delete(&url).unwrap();
    }
}
