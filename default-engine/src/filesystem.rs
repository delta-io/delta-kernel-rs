use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{self, DynObjectStore, ObjectStoreExt as _, PutMode};
use delta_kernel::{
    CancellationTokenRef, FileMeta, FileSlice, KernelError, KernelResult, KernelResultIterator,
    StorageHandler, keep_listing,
};
use futures::future::ready;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use itertools::Itertools;
use url::Url;

use crate::UrlExt;
use crate::executor::TaskExecutor;

#[derive(Debug)]
pub struct ObjectStoreStorageHandler<E: TaskExecutor> {
    inner: Arc<DynObjectStore>,
    task_executor: Arc<E>,
    readahead: usize,
}

impl<E: TaskExecutor> ObjectStoreStorageHandler<E> {
    pub(crate) fn new(store: Arc<DynObjectStore>, task_executor: Arc<E>) -> Self {
        Self {
            inner: store,
            task_executor,
            readahead: 10,
        }
    }

    /// Sets the readahead for file reads and batched HEAD requests.
    pub fn with_readahead(mut self, readahead: usize) -> Self {
        self.readahead = readahead;
        self
    }

    fn list_from_iter(
        &self,
        path: &Url,
        end: Option<&Url>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        super::stream_future_to_cancellable_iter(
            self.task_executor.clone(),
            list_from_impl(self.inner.clone(), path.clone(), end.cloned()),
            cancellation_token,
        )
    }
}

/// Native async implementation for list_from.
///
/// Storage metrics are emitted by the outer [`MeteredStorageHandler`] wrapping this
/// handler (e.g. inside `DefaultEngine`'s `storage_handler()`), so this function just
/// returns the raw stream.
///
/// When `end` is set, ordered stores apply the exclusive bound on the object_store stream so
/// later pages are not fetched. Unordered stores still walk the prefix, but drop entries at or
/// after `end` before sorting.
///
/// [`MeteredStorageHandler`]: delta_kernel::metrics::MeteredStorageHandler
async fn list_from_impl(
    store: Arc<DynObjectStore>,
    path: Url,
    end: Option<Url>,
) -> KernelResult<BoxStream<'static, KernelResult<FileMeta>>> {
    // The offset is used for list-after; the prefix is used to restrict the listing to a specific
    // directory. Unfortunately, `Path` provides no easy way to check whether a name is
    // directory-like, because it strips trailing /, so we're reduced to manually checking the
    // original URL.
    let offset = Path::from_url_path(path.path())?;
    let prefix = if path.path().ends_with('/') {
        offset.clone()
    } else {
        let mut parts = offset.parts().collect_vec();
        if parts.pop().is_none() {
            return Err(KernelError::Generic(format!(
                "Offset path must not be a root directory. Got: '{path}'",
            )));
        }
        Path::from_iter(parts)
    };

    let has_ordered_listing = supports_ordered_listing(&path);

    let stream = store
        .list_with_offset(Some(&prefix), &offset)
        .map(move |meta| {
            let meta = meta?;
            let mut location = path.clone();
            // Unlike set_path, this escapes literal '%' characters in object keys.
            location
                .path_segments_mut()
                .map_err(|()| {
                    KernelError::InvalidTableLocation(format!("Invalid listing URL: {path}"))
                })?
                .clear()
                .extend(meta.location.parts());
            Ok(FileMeta {
                location,
                last_modified: meta.last_modified.timestamp_millis(),
                size: meta.size,
            })
        });

    if !has_ordered_listing {
        // Local filesystem doesn't return a sorted list. Drop entries at or after `end` before
        // sorting so protocol subdirs (e.g. `_staged_commits/`) are not part of the sort.
        let mut items: Vec<_> = stream
            .filter(move |item| ready(keep_listing(item, end.as_ref())))
            .try_collect()
            .await?;
        items.sort_unstable();
        Ok(Box::pin(stream::iter(items.into_iter().map(Ok))))
    } else {
        let stream = stream.take_while(move |item| ready(keep_listing(item, end.as_ref())));
        Ok(Box::pin(stream))
    }
}

/// Native async implementation for read_files
async fn read_files_impl(
    store: Arc<DynObjectStore>,
    files: Vec<FileSlice>,
    readahead: usize,
) -> KernelResult<BoxStream<'static, KernelResult<Bytes>>> {
    let files = stream::iter(files).map(move |(url, range)| {
        let store = store.clone();
        async move {
            // File URLs need OS path conversion. Other schemes need object-store URL decoding so
            // already escaped path segments do not get escaped again.
            let path = if url.scheme() == "file" {
                let file_path = url.to_file_path().map_err(|_| {
                    KernelError::InvalidTableLocation(format!("Invalid file URL: {url}"))
                })?;
                Path::from_absolute_path(file_path).map_err(|e| {
                    KernelError::InvalidTableLocation(format!("Invalid file path: {e}"))
                })?
            } else {
                Path::from_url_path(url.path())?
            };
            if url.is_presigned() {
                // have to annotate type here or rustc can't figure it out
                Ok::<bytes::Bytes, KernelError>(reqwest::get(url).await?.bytes().await?)
            } else if let Some(rng) = range {
                Ok(store.get_range(&path, rng).await?)
            } else {
                let result = store.get(&path).await?;
                Ok(result.bytes().await?)
            }
        }
    });

    // We allow executing up to `readahead` futures concurrently and
    // buffer the results. This allows us to achieve async concurrency.
    Ok(Box::pin(files.buffered(readahead)))
}

/// Native async implementation for copy_atomic
async fn copy_atomic_impl(
    store: Arc<DynObjectStore>,
    src_path: Path,
    dest_path: Path,
) -> KernelResult<()> {
    // Read source file then write atomically with PutMode::Create. Note that a GET/PUT is not
    // necessarily atomic, but since the source file is immutable, we aren't exposed to the
    // possibility of source file changing while we do the PUT.
    let data = store.get(&src_path).await?.bytes().await?;
    store
        .put_opts(&dest_path, data.into(), PutMode::Create.into())
        .await
        .map_err(|e| match e {
            object_store::Error::AlreadyExists { .. } => {
                KernelError::FileAlreadyExists(dest_path.into())
            }
            e => e.into(),
        })?;
    Ok(())
}

/// Native async implementation for put
async fn put_impl(
    store: Arc<DynObjectStore>,
    path: Path,
    data: Bytes,
    overwrite: bool,
) -> KernelResult<()> {
    let put_mode = if overwrite {
        PutMode::Overwrite
    } else {
        PutMode::Create
    };
    let result = store.put_opts(&path, data.into(), put_mode.into()).await;
    result.map_err(|e| match e {
        object_store::Error::AlreadyExists { .. } => KernelError::FileAlreadyExists(path.into()),
        e => e.into(),
    })?;
    Ok(())
}

/// Native async implementation for delete.
async fn delete_impl(store: Arc<DynObjectStore>, path: Path) -> KernelResult<()> {
    match store.delete(&path).await {
        Ok(()) => Ok(()),
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Native async implementation for head
async fn head_impl(store: Arc<DynObjectStore>, url: Url) -> KernelResult<FileMeta> {
    let meta = store.head(&Path::from_url_path(url.path())?).await?;
    Ok(FileMeta {
        location: url,
        last_modified: meta.last_modified.timestamp_millis(),
        size: meta.size,
    })
}

impl<E: TaskExecutor> StorageHandler for ObjectStoreStorageHandler<E> {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.list_from_iter(path, end, None)
    }

    fn list_from_with_cancellation(
        &self,
        path: &Url,
        end: Option<&Url>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.list_from_iter(path, end, cancellation_token)
    }

    /// Read data specified by the start and end offset from the file.
    ///
    /// This will return the data in the same order as the provided file slices.
    ///
    /// Multiple reads may occur in parallel, depending on the configured readahead.
    /// See [`Self::with_readahead`].
    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        self.read_files_with_cancellation(files, None)
    }

    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        let future = read_files_impl(self.inner.clone(), files, self.readahead);
        let iter = super::stream_future_to_cancellable_iter(
            self.task_executor.clone(),
            future,
            cancellation_token,
        )?;
        Ok(iter)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        let path = Path::from_url_path(path.path())?;
        self.task_executor
            .block_on(put_impl(self.inner.clone(), path, data, overwrite))
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        let src_path = Path::from_url_path(src.path())?;
        let dest_path = Path::from_url_path(dest.path())?;
        let future = copy_atomic_impl(self.inner.clone(), src_path, dest_path);
        self.task_executor.block_on(future)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        let future = head_impl(self.inner.clone(), path.clone());
        self.task_executor.block_on(future)
    }

    fn head_files<'a>(
        &'a self,
        paths: &'a [Url],
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta> + 'a>> {
        if let [path] = paths {
            return Ok(Box::new(std::iter::once_with(|| self.head(path))));
        }
        let store = self.inner.clone();
        let heads = stream::iter(paths.to_vec())
            .map(move |path| head_impl(store.clone(), path))
            .buffered(self.readahead.max(1));
        super::stream_future_to_cancellable_iter(
            self.task_executor.clone(),
            ready(Ok(heads.boxed())),
            None,
        )
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        let path = Path::from_url_path(path.path())?;
        self.task_executor
            .block_on(delete_impl(self.inner.clone(), path))
    }
}

/// Returns whether or not the [Url] can support ordered listing.
///
/// When this returns false the default engine will need to collect a stream before returning,
/// which has a performance impact
///
/// The current known situations where there are unordered listings are with filesystems and AWS S3
/// Express One Zone directory buckets
///
/// Although the `object_store` crate explicitly says it _does not_ return a sorted listing, in
/// practice many implementations actually do:
/// - AWS: [`ListObjectsV2`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)
///   states: "For general purpose buckets, ListObjectsV2 returns objects in lexicographical order
///   based on their key names."
/// - Azure: Docs state [here](https://learn.microsoft.com/en-us/rest/api/storageservices/enumerating-blob-resources):
///   "A listing operation returns an XML response that contains all or part of the requested list.
///   The operation returns entities in alphabetical order."
/// - GCP: The [main](https://cloud.google.com/storage/docs/xml-api/get-bucket-list) doc doesn't indicate
///   order, but [this page](https://cloud.google.com/storage/docs/xml-api/get-bucket-list) does say:
///   "This page shows you how to list the [objects](https://cloud.google.com/storage/docs/objects)
///   stored in your Cloud Storage buckets, which are ordered in the list lexicographically by
///   name."
fn supports_ordered_listing(url: &Url) -> bool {
    !((url.scheme() == "file")
        // S3 Directory Buckets
        || url.domain().map(|d| d.contains("--x-s3")).unwrap_or(false)
        // S3 Directory Bucket Access Points
        || url.domain().map(|d| d.contains("-xa-s3")).unwrap_or(false))
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::time::Duration;

    use delta_kernel::object_store::ObjectStore as _;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::schema::schema_ref;
    use delta_kernel::{Engine as _, Snapshot};
    use delta_kernel_default_engine_test_utils::current_time_duration;
    use itertools::Itertools;
    use test_utils::{create_table_and_load_snapshot, delta_path_for_version};

    use super::*;
    use crate::DefaultEngineBuilder;
    use crate::executor::tokio::TokioBackgroundExecutor;

    fn setup_test() -> (
        tempfile::TempDir,
        Arc<LocalFileSystem>,
        ObjectStoreStorageHandler<TokioBackgroundExecutor>,
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalFileSystem::new());
        let executor = Arc::new(TokioBackgroundExecutor::new());
        let handler = ObjectStoreStorageHandler::new(store.clone(), executor);
        (tmp, store, handler)
    }

    #[test]
    fn test_ordered_listing_for_url() {
        for (u, expected) in &[
            (Url::parse("file:///dev/null").unwrap(), false),
            (Url::parse("s3://robbert").unwrap(), true),
            (Url::parse("s3://robbert/likes/paths").unwrap(), true),
            (Url::parse("s3://robbie-one-zone--x-s3").unwrap(), false),
            (
                Url::parse("https://robbie-one-zone-xa-s3.us-east-2.amazonaws.biz").unwrap(),
                false,
            ),
        ] {
            assert_eq!(
                *expected,
                supports_ordered_listing(u),
                "expected {expected} on {u:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_read_files() {
        let tmp = tempfile::tempdir().unwrap();
        let tmp_store = LocalFileSystem::new_with_prefix(tmp.path()).unwrap();

        let data = Bytes::from("kernel-data");
        tmp_store
            .put(&Path::from("a"), data.clone().into())
            .await
            .unwrap();
        tmp_store
            .put(&Path::from("b"), data.clone().into())
            .await
            .unwrap();
        tmp_store
            .put(&Path::from("c"), data.clone().into())
            .await
            .unwrap();

        let mut url = Url::from_directory_path(tmp.path()).unwrap();

        let store = Arc::new(LocalFileSystem::new());
        let executor = Arc::new(TokioBackgroundExecutor::new());
        let storage = ObjectStoreStorageHandler::new(store, executor);

        let mut slices: Vec<FileSlice> = Vec::new();

        let mut url1 = url.clone();
        url1.set_path(&format!("{}/b", url.path()));
        slices.push((url1.clone(), Some(Range { start: 0, end: 6 })));
        slices.push((url1, Some(Range { start: 7, end: 11 })));

        url.set_path(&format!("{}/c", url.path()));
        slices.push((url, Some(Range { start: 4, end: 9 })));
        dbg!("Slices are: {}", &slices);
        let data: Vec<Bytes> = storage.read_files(slices).unwrap().try_collect().unwrap();

        assert_eq!(data.len(), 3);
        assert_eq!(data[0], Bytes::from("kernel"));
        assert_eq!(data[1], Bytes::from("data"));
        assert_eq!(data[2], Bytes::from("el-da"));
    }

    #[tokio::test]
    async fn read_files_decodes_non_file_url_paths_once() {
        let store = Arc::new(InMemory::new());

        let data = Bytes::from("kernel-data");
        store
            .put(&Path::from("hello, world!"), data.clone().into())
            .await
            .unwrap();

        let executor = Arc::new(TokioBackgroundExecutor::new());
        let storage = ObjectStoreStorageHandler::new(store, executor);
        let file_url = Url::parse("memory:///hello%2C%20world%21").unwrap();

        let read_back: Vec<Bytes> = storage
            .read_files(vec![(file_url, None)])
            .unwrap()
            .try_collect()
            .unwrap();

        assert_eq!(read_back, vec![data]);
    }

    #[tokio::test]
    async fn test_file_meta_is_correct() {
        let store = Arc::new(InMemory::new());

        let begin_time = current_time_duration().unwrap();

        let data = Bytes::from("kernel-data");
        let name = delta_path_for_version(1, "json");
        store.put(&name, data.clone().into()).await.unwrap();

        let table_root = Url::parse("memory:///").expect("valid url");
        let engine = DefaultEngineBuilder::new(store).build();
        let files: Vec<_> = engine
            .storage_handler()
            .list_from(
                &table_root.join("_delta_log").unwrap().join("0").unwrap(),
                None,
            )
            .unwrap()
            .try_collect()
            .unwrap();

        assert!(!files.is_empty());
        for meta in files.into_iter() {
            let meta_time = Duration::from_millis(meta.last_modified.try_into().unwrap());
            assert!(meta_time.abs_diff(begin_time) < Duration::from_secs(10));
        }
    }
    #[tokio::test]
    async fn test_default_engine_listing() {
        let tmp = tempfile::tempdir().unwrap();
        let tmp_store = LocalFileSystem::new_with_prefix(tmp.path()).unwrap();
        let data = Bytes::from("kernel-data");

        let expected_names: Vec<Path> =
            (0..10).map(|i| delta_path_for_version(i, "json")).collect();

        // put them in in reverse order
        for name in expected_names.iter().rev() {
            tmp_store.put(name, data.clone().into()).await.unwrap();
        }

        let url = Url::from_directory_path(tmp.path()).unwrap();
        let store = Arc::new(LocalFileSystem::new());
        let engine = DefaultEngineBuilder::new(store).build();
        let files = engine
            .storage_handler()
            .list_from(&url.join("_delta_log").unwrap().join("0").unwrap(), None)
            .unwrap();
        let mut len = 0;
        for (file, expected) in files.zip(expected_names.iter()) {
            assert!(
                file.as_ref()
                    .unwrap()
                    .location
                    .path()
                    .ends_with(expected.as_ref()),
                "{} does not end with {}",
                file.unwrap().location.path(),
                expected
            );
            len += 1;
        }
        assert_eq!(len, 10, "list_from should have returned 10 files");
    }

    #[tokio::test]
    async fn list_from_rejects_url_without_path_segments() {
        let store = Arc::new(InMemory::new());
        // A non-empty listing is needed to reach URL construction.
        store
            .put(&Path::from("table/file.json"), "data".into())
            .await
            .unwrap();

        // mailto: URLs cannot be modified through path_segments_mut().
        let directory_url = Url::parse("mailto:table/").unwrap();
        let error = list_from_impl(store, directory_url, None)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();

        assert!(
            matches!(&error, KernelError::InvalidTableLocation(message)
                if message == "Invalid listing URL: mailto:table/"),
            "unexpected error: {error:?}"
        );
    }

    #[rstest::rstest]
    #[case("table", "table")]
    #[case("table%2F", "table%252F")]
    #[case("table%252F", "table%25252F")]
    #[case("table%41", "table%2541")]
    #[case("table%20", "table%2520")]
    #[case("table%", "table%25")]
    #[case("table name", "table%20name")]
    #[case("table?#", "table%3F%23")]
    #[case("table\u{e9}", "table%C3%A9")]
    #[case("parent/%2E", "parent/%252E")]
    #[case("parent/%2e%2e", "parent/%252e%252e")]
    #[tokio::test]
    async fn list_from_preserves_table_paths(
        #[case] raw_table_name: &str,
        #[case] encoded_table_name: &str,
        #[values(1, 3)] file_count: usize,
    ) {
        // === Prepare objects under the literal table name ===
        let store = Arc::new(InMemory::new());
        for index in (0..file_count).rev() {
            let key = Path::parse(format!("{raw_table_name}/file_{index}.json")).unwrap();
            store.put(&key, "data".into()).await.unwrap();
        }

        // === Call the listing implementation using the escaped directory URL ===
        let directory_url = Url::parse(&format!("s3://bucket/{encoded_table_name}/")).unwrap();
        let files: Vec<_> = list_from_impl(store, directory_url, None)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        // === Check that every returned URL preserves the table name and file order ===
        assert_eq!(files.len(), file_count);
        for (index, file) in files.iter().enumerate() {
            assert_eq!(
                file.location.as_str(),
                format!("s3://bucket/{encoded_table_name}/file_{index}.json")
            );
        }
    }

    // Decoding a listed URL must recover the raw key, including literal text such as "%2F".
    // Cloud URL schemes use an in-memory store here, so the test needs no network access.
    #[rstest::rstest]
    #[case("table", "table")]
    #[case("table%2F", "table%252F")]
    #[case("table%252F", "table%25252F")]
    #[case("table%41", "table%2541")]
    #[case("table%20", "table%2520")]
    #[case("table%", "table%25")]
    #[case("table name", "table%20name")]
    #[case("table?#", "table%3F%23")]
    #[case("table\u{e9}", "table%C3%A9")]
    #[tokio::test]
    async fn in_memory_store_listing_preserves_object_keys(
        #[case] raw_name: &str,
        #[case] encoded_name: &str,
        #[values(
            "s3://bucket/",
            "gs://bucket/",
            "az://container/",
            "https://example.test/"
        )]
        base_url: &str,
    ) {
        // === Prepare objects using their literal names ===
        let store = Arc::new(InMemory::new());
        let expected_data = Bytes::from("kernel-data");
        let expected_keys: Vec<_> = (0..3)
            .map(|version| {
                Path::parse(format!(
                    "{raw_name}/_delta_log/{version:020}.{raw_name}.json"
                ))
                .unwrap()
            })
            .collect();

        // Insert in reverse order so the assertions below also check the returned version order.
        for key in expected_keys.iter().rev() {
            store.put(key, expected_data.clone().into()).await.unwrap();
        }

        let engine = DefaultEngineBuilder::new(store.clone()).build();
        let storage = engine.storage_handler();

        // === List using the correctly escaped directory URL ===
        let directory_url = Url::parse(&format!("{base_url}{encoded_name}/_delta_log/")).unwrap();
        let listed_files: Vec<_> = storage
            .list_from(&directory_url, None)
            .unwrap()
            .try_collect()
            .unwrap();

        // === Check the listing and read each returned URL ===
        assert_eq!(listed_files.len(), expected_keys.len());
        for (version, (file, key)) in listed_files.iter().zip(&expected_keys).enumerate() {
            // For example, raw "table%2F" must appear as "table%252F" in the URL.
            assert_eq!(
                file.location.as_str(),
                format!("{directory_url}{version:020}.{encoded_name}.json")
            );
            assert_eq!(Path::from_url_path(file.location.path()).unwrap(), *key);

            // Constructing the URL must preserve the object's size and modification time.
            let metadata = store.head(key).await.unwrap();
            assert_eq!(file.size, metadata.size);
            assert_eq!(
                file.last_modified,
                metadata.last_modified.timestamp_millis()
            );

            // Reading a listed URL must return the original bytes.
            let read_back: Vec<_> = storage
                .read_files(vec![(file.location.clone(), None)])
                .unwrap()
                .try_collect()
                .unwrap();
            assert_eq!(read_back, vec![expected_data.clone()]);
        }

        // Resuming after the first listed URL must exclude that file and keep the remaining order.
        let after_first: Vec<_> = storage
            .list_from(&listed_files[0].location, None)
            .unwrap()
            .try_collect()
            .unwrap();
        assert_eq!(after_first, listed_files[1..]);
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn listed_url_reads_original_object_when_decoded_key_exists(
        #[values(
            "s3://bucket/",
            "gs://bucket/",
            "az://container/",
            "https://example.test/"
        )]
        base_url: &str,
    ) {
        let store = Arc::new(InMemory::new());
        let expected_data = Bytes::from("kernel-data");
        let original_key = Path::parse("table%41/file%41.json").unwrap();
        store
            .put(&original_key, expected_data.clone().into())
            .await
            .unwrap();

        // "%41" decodes to "A". Different bytes expose a read from the wrong existing key.
        let decoy_key = Path::parse("tableA/fileA.json").unwrap();
        store.put(&decoy_key, "wrong file".into()).await.unwrap();

        let engine = DefaultEngineBuilder::new(store).build();
        let storage = engine.storage_handler();
        let directory_url = Url::parse(&format!("{base_url}table%2541/")).unwrap();
        let listed_files: Vec<_> = storage
            .list_from(&directory_url, None)
            .unwrap()
            .try_collect()
            .unwrap();
        assert_eq!(listed_files.len(), 1);

        let read_back: Vec<_> = storage
            .read_files(vec![(listed_files[0].location.clone(), None)])
            .unwrap()
            .try_collect()
            .unwrap();
        assert_eq!(read_back, vec![expected_data]);
    }

    // Check the same name preservation on disk, where reading file:// URLs uses OS path conversion.
    #[rstest::rstest]
    #[tokio::test]
    async fn listing_preserves_literal_percent_in_local_paths(
        #[values("table", "table%2F", "table%252F", "table%41", "table%20", "table%")]
        raw_directory: &str,
    ) {
        // === Prepare a real file inside the literal directory name ===
        let (tmp, store, storage) = setup_test();
        let file_path = tmp
            .path()
            .join(raw_directory)
            .join("_delta_log/00000000000000000001.json");
        let key = Path::from_absolute_path(&file_path).unwrap();
        let expected_data = Bytes::from("kernel-data");
        store.put(&key, expected_data.clone().into()).await.unwrap();

        // === List the directory using a file:// URL ===
        let directory_url = Url::from_directory_path(file_path.parent().unwrap()).unwrap();
        let listed_files: Vec<_> = storage
            .list_from(&directory_url, None)
            .unwrap()
            .try_collect()
            .unwrap();

        // === Check that the listed URL points to the file we created and reads its bytes ===
        let expected_url = Url::from_file_path(&file_path).unwrap();
        assert_eq!(listed_files.len(), 1);
        assert_eq!(listed_files[0].location, expected_url);

        let read_back: Vec<_> = storage
            .read_files(vec![(listed_files[0].location.clone(), None)])
            .unwrap()
            .try_collect()
            .unwrap();
        assert_eq!(read_back, vec![expected_data]);
    }

    #[tokio::test]
    async fn test_copy() {
        let (tmp, store, handler) = setup_test();

        // basic
        let data = Bytes::from("test-data");
        let src_path = Path::from_absolute_path(tmp.path().join("src.txt")).unwrap();
        store.put(&src_path, data.clone().into()).await.unwrap();
        let src_url = Url::from_file_path(tmp.path().join("src.txt")).unwrap();
        let dest_url = Url::from_file_path(tmp.path().join("dest.txt")).unwrap();
        assert!(handler.copy_atomic(&src_url, &dest_url).is_ok());
        let dest_path = Path::from_absolute_path(tmp.path().join("dest.txt")).unwrap();
        assert_eq!(
            store.get(&dest_path).await.unwrap().bytes().await.unwrap(),
            data
        );

        // copy to existing fails
        assert!(matches!(
            handler.copy_atomic(&src_url, &dest_url),
            Err(KernelError::FileAlreadyExists(_))
        ));

        // copy from non-existing fails
        let missing_url = Url::from_file_path(tmp.path().join("missing.txt")).unwrap();
        let new_dest_url = Url::from_file_path(tmp.path().join("new_dest.txt")).unwrap();
        assert!(handler.copy_atomic(&missing_url, &new_dest_url).is_err());
    }

    #[tokio::test]
    async fn test_head() {
        let (tmp, store, handler) = setup_test();

        let data = Bytes::from("test-content");
        let file_path = Path::from_absolute_path(tmp.path().join("test.txt")).unwrap();
        let write_time = current_time_duration().unwrap();
        store.put(&file_path, data.clone().into()).await.unwrap();

        let file_url = Url::from_file_path(tmp.path().join("test.txt")).unwrap();
        let file_meta = handler.head(&file_url).unwrap();

        assert_eq!(file_meta.location, file_url);
        assert_eq!(file_meta.size, data.len() as u64);

        // Verify timestamp is within the expected range
        let meta_time = Duration::from_millis(file_meta.last_modified as u64);
        assert!(
            meta_time.abs_diff(write_time) < Duration::from_millis(100),
            "last_modified timestamp should be around {} ms, but was {} ms",
            write_time.as_millis(),
            meta_time.as_millis()
        );
    }

    #[tokio::test]
    async fn test_head_non_existent() {
        let (tmp, _store, handler) = setup_test();

        let missing_url = Url::from_file_path(tmp.path().join("missing.txt")).unwrap();
        let result = handler.head(&missing_url);

        assert!(matches!(result, Err(KernelError::FileNotFound(_))));
    }

    #[test]
    fn head_files_preserves_request_and_error_order() {
        let (tmp, _, handler) = setup_test();
        let url = |name| Url::from_file_path(tmp.path().join(name)).unwrap();
        let paths = [url("z"), url("a"), url("missing")];
        handler
            .put(&paths[0], Bytes::from_static(b"longer"), false)
            .unwrap();
        handler
            .put(&paths[1], Bytes::from_static(b"a"), false)
            .unwrap();

        let mut results = handler.head_files(&paths).unwrap();
        assert_eq!(
            results.next().unwrap().unwrap(),
            handler.head(&paths[0]).unwrap()
        );
        assert_eq!(
            results.next().unwrap().unwrap(),
            handler.head(&paths[1]).unwrap()
        );
        assert!(matches!(
            results.next(),
            Some(Err(KernelError::FileNotFound(_)))
        ));
    }

    #[test]
    fn test_put() {
        let (tmp, _store, handler) = setup_test();

        let data = Bytes::from("put-test-data");
        let file_url = Url::from_file_path(tmp.path().join("put.txt")).unwrap();
        handler.put(&file_url, data.clone(), false).unwrap();

        // Read back via read_files and verify content
        let read_back: Vec<Bytes> = handler
            .read_files(vec![(file_url, None)])
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(read_back.len(), 1);
        assert_eq!(read_back[0], data);
    }

    #[test]
    fn test_put_already_exists() {
        let (tmp, _store, handler) = setup_test();

        let data = Bytes::from("original");
        let file_url = Url::from_file_path(tmp.path().join("put.txt")).unwrap();
        handler.put(&file_url, data, false).unwrap();

        // Second put with overwrite=false should fail
        let new_data = Bytes::from("updated");
        assert!(matches!(
            handler.put(&file_url, new_data.clone(), false),
            Err(KernelError::FileAlreadyExists(_))
        ));

        // Put with overwrite=true should succeed
        handler.put(&file_url, new_data.clone(), true).unwrap();

        // Verify the content was overwritten
        let read_back: Vec<Bytes> = handler
            .read_files(vec![(file_url, None)])
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(read_back.len(), 1);
        assert_eq!(read_back[0], new_data);
    }

    #[test]
    fn test_delete() {
        let (tmp, _store, handler) = setup_test();

        let data = Bytes::from("delete-test-data");
        let file_url = Url::from_file_path(tmp.path().join("delete.txt")).unwrap();
        handler.put(&file_url, data, false).unwrap();

        handler.delete(&file_url).unwrap();

        assert!(matches!(
            handler.head(&file_url),
            Err(KernelError::FileNotFound(_))
        ));
    }

    #[test]
    fn test_delete_nonexistent_is_ok() {
        let (tmp, _store, handler) = setup_test();

        let missing_url = Url::from_file_path(tmp.path().join("missing.txt")).unwrap();
        assert!(matches!(
            handler.head(&missing_url),
            Err(KernelError::FileNotFound(_))
        ));
        handler.delete(&missing_url).unwrap();
    }
    // The cancellation-aware overrides feed the racing helper, so an already-cancelled token stops
    // the operation instead of performing I/O.
    #[test]
    fn precancelled_token_short_circuits_list_and_read() {
        let (tempdir, _store, handler) = setup_test();
        let url = Url::from_directory_path(tempdir.path()).unwrap();
        let token: CancellationTokenRef = Arc::new(test_utils::TestCancellationToken::cancelled());

        let listed = handler.list_from_with_cancellation(&url, None, Some(token.clone()));
        assert!(matches!(listed, Err(KernelError::Cancelled)));

        let read = handler.read_files_with_cancellation(vec![(url, None)], Some(token));
        assert!(matches!(read, Err(KernelError::Cancelled)));
    }

    // Upper-bound comparison uses percent-decoded paths, so a caller-built bound that still
    // contains unreserved escapes (t%61ble) matches listed locations rebuilt from object keys.
    #[rstest::rstest]
    #[case::ordered("s3://bucket/")]
    #[case::unordered("file:///")]
    #[tokio::test]
    async fn list_from_upper_bound_preserves_commits_under_encoded_roots(
        #[case] origin: &str,
        #[values("table/", "t%61ble/")] table_dir: &str,
        #[values(":", "00000000000000000001")] upper: &str,
    ) {
        let store = Arc::new(InMemory::new());
        let commit = "table/_delta_log/00000000000000000000.json";
        store
            .put(&Path::from(commit), Bytes::new().into())
            .await
            .unwrap();

        let origin = Url::parse(origin).unwrap();
        let log_root = origin.join(table_dir).unwrap().join("_delta_log/").unwrap();
        let start = log_root.join("00000000000000000000").unwrap();
        let expected = vec![origin.join(commit).unwrap()];
        let unbounded: Vec<_> = list_from_impl(store.clone(), start.clone(), None)
            .await
            .unwrap()
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(unbounded, expected);

        let bounded: Vec<_> = list_from_impl(store, start, Some(log_root.join(upper).unwrap()))
            .await
            .unwrap()
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(bounded, expected);
    }

    #[rstest::rstest]
    fn snapshot_upper_bound_preserves_tables_under_encoded_roots(
        #[values("s3://bucket/table/", "s3://bucket/t%61ble/")] table_root: &str,
    ) {
        let engine = DefaultEngineBuilder::new(Arc::new(InMemory::new())).build();
        let created = create_table_and_load_snapshot(
            "s3://bucket/table/",
            schema_ref! { nullable "id": LONG },
            &engine,
            &[],
        )
        .unwrap();

        let loaded = Snapshot::builder_for(table_root).build(&engine).unwrap();
        assert_eq!(loaded.version(), created.version());
        assert_eq!(loaded.schema(), created.schema());
    }

    // Ordered stores stream in native/object-key order. Comparing the bound in that same
    // percent-decoded space keeps take_while from stopping early on URL-string reorderings.
    #[rstest::rstest]
    #[case::ascii("a.json", ["a.json", "z.json"], "m", &["a.json"])]
    #[case::unicode_after_bound("é.json", ["z.json", "é.json"], "m", &[])]
    #[case::unicode_stops_after_z("é.json", ["z.json", "é.json"], "~", &["z.json"])]
    #[tokio::test]
    async fn list_from_upper_bound_follows_decoded_path_order(
        #[case] filename: &str,
        #[case] native_order: [&str; 2],
        #[case] upper: &str,
        #[case] expected_names: &[&str],
        #[values("s3://bucket/", "file:///")] origin: &str,
    ) {
        let store = Arc::new(InMemory::new());
        for name in ["z.json", filename] {
            store
                .put(
                    &Path::parse(format!("dir/{name}")).unwrap(),
                    Bytes::new().into(),
                )
                .await
                .unwrap();
        }
        // InMemory preserves native key order, like an ordinary S3 bucket.
        let native: Vec<_> = store
            .list(Some(&Path::from("dir")))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            native,
            native_order.map(|name| Path::parse(format!("dir/{name}")).unwrap())
        );

        let start = Url::parse(origin).unwrap().join("dir/").unwrap();
        let end = start.join(upper).unwrap();
        let expected: Vec<_> = expected_names
            .iter()
            .map(|name| start.join(name).unwrap())
            .collect();

        let bounded: Vec<_> = list_from_impl(store, start, Some(end))
            .await
            .unwrap()
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(bounded, expected);
    }
}
