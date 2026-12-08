//! Kernel file operations over an engine-provided object store.
use std::sync::Arc;

use bytes::Bytes;
use futures::future::ready;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use itertools::Itertools;
use url::Url;

use crate::object_store::path::Path;
use crate::object_store::{self, DynObjectStore, ObjectStoreExt as _, PutMode};
use crate::{FileMeta, FileSlice, KernelError, KernelResult, keep_listing};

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
/// [`MeteredStorageHandler`]: crate::metrics::MeteredStorageHandler
pub async fn list_from(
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

/// Native async implementation for copy_atomic
pub async fn copy_atomic(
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
pub async fn put(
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
pub async fn delete(store: Arc<DynObjectStore>, path: Path) -> KernelResult<()> {
    match store.delete(&path).await {
        Ok(()) => Ok(()),
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Native async implementation for head
pub async fn head(store: Arc<DynObjectStore>, url: Url) -> KernelResult<FileMeta> {
    let meta = store.head(&Path::from_url_path(url.path())?).await?;
    Ok(FileMeta {
        location: url,
        last_modified: meta.last_modified.timestamp_millis(),
        size: meta.size,
    })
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
pub fn supports_ordered_listing(url: &Url) -> bool {
    !((url.scheme() == "file")
        // S3 Directory Buckets
        || url.domain().map(|d| d.contains("--x-s3")).unwrap_or(false)
        // S3 Directory Bucket Access Points
        || url.domain().map(|d| d.contains("-xa-s3")).unwrap_or(false))
}

/// Classifies file URLs for direct HTTP reads.
pub trait UrlExt {
    /// Check if a given url is a presigned url and can be used
    // to access the object store via simple http requests
    fn is_presigned(&self) -> bool;
}

impl UrlExt for Url {
    fn is_presigned(&self) -> bool {
        // We search a URL query string for these keys to see if we should consider it a presigned
        // URL:
        // - AWS: https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
        // - Cloudflare R2: https://developers.cloudflare.com/r2/api/s3/presigned-urls/
        // - Azure Blob (SAS): https://learn.microsoft.com/en-us/rest/api/storageservices/create-user-delegation-sas#version-2020-12-06-and-later
        // - Google Cloud Storage: https://cloud.google.com/storage/docs/authentication/signatures
        // - Alibaba Cloud OSS: https://www.alibabacloud.com/help/en/oss/user-guide/upload-files-using-presigned-urls
        // - Databricks presigned URLs
        const PRESIGNED_KEYS: &[&str] = &[
            "X-Amz-Signature",
            "sp",
            "X-Goog-Credential",
            "X-OSS-Credential",
            "X-Databricks-Signature",
        ];
        matches!(self.scheme(), "http" | "https")
            && self
                .query_pairs()
                .any(|(k, _)| PRESIGNED_KEYS.iter().any(|p| k.eq_ignore_ascii_case(p)))
    }
}

/// Read one object or range, delegating presigned URLs directly to an unauthenticated HTTP client.
pub async fn read_file<F: Future<Output = KernelResult<Bytes>>>(
    store: &DynObjectStore,
    (url, range): FileSlice,
    presigned: impl FnOnce(Url) -> F,
) -> KernelResult<Bytes> {
    // File URLs need OS path conversion. Other schemes need object-store URL decoding so
    // already escaped path segments do not get escaped again.
    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "arrow-59", feature = "arrow-60")
    ))]
    let path = if url.scheme() == "file" {
        let file_path = url
            .to_file_path()
            .map_err(|_| KernelError::InvalidTableLocation(format!("Invalid file URL: {url}")))?;
        Path::from_absolute_path(file_path)
            .map_err(|e| KernelError::InvalidTableLocation(format!("Invalid file path: {e}")))?
    } else {
        Path::from_url_path(url.path())?
    };
    #[cfg(not(all(
        not(target_arch = "wasm32"),
        any(feature = "arrow-59", feature = "arrow-60")
    )))]
    let path = Path::from_url_path(url.path())?;
    if url.is_presigned() {
        presigned(url).await
    } else if let Some(range) = range {
        Ok(store.get_range(&path, range).await?)
    } else {
        Ok(store.get(&path).await?.bytes().await?)
    }
}
