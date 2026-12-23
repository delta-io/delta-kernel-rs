//! # The Default Engine
//!
//! The default implementation of [`Engine`] is [`DefaultEngine`].
//!
//! The underlying implementations use asynchronous IO. Async tasks are run on
//! a separate thread pool, provided by the [`TaskExecutor`] trait. Read more in
//! the [executor] module.

use std::future::Future;
use std::num::NonZero;
use std::sync::Arc;

use delta_kernel::engine::arrow_conversion::TryFromArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_expression::ArrowEvaluationHandler;
use delta_kernel::metrics::{MeteredJsonHandler, MeteredParquetHandler, MeteredStorageHandler};
use delta_kernel::object_store::DynObjectStore;
use delta_kernel::schema::Schema;
use delta_kernel::transaction::BoundWriteContext;
use delta_kernel::{
    CancellationTokenRef, Engine, EngineData, EvaluationHandler, JsonHandler, KernelError,
    KernelResult, KernelResultIterator, ParquetHandler, StorageHandler,
};
use futures::future::{self, Either};
use futures::stream::{BoxStream, StreamExt as _};
use url::Url;

use self::executor::TaskExecutor;
use self::filesystem::ObjectStoreStorageHandler;
use self::json::DefaultJsonHandler;
use self::parquet::DefaultParquetHandler;

pub mod executor;
pub mod file_stream;
pub mod filesystem;
pub mod json;
pub mod parquet;
pub mod rest_store;
pub mod stats;
pub mod storage;

#[cfg(test)]
mod stats_verifier_tests;

/// Converts a Stream-producing future to a synchronous iterator, each blocking poll raced against
/// the cancellation token. When the token fires, the iterator yields a single
/// `Err(KernelError::Cancelled)` and then ends, abandoning the in-flight read (dropping the stream
/// releases its buffered work). With a `None` token, cancellation never fires.
///
/// This method performs the initial blocking call to extract the stream from the future, and each
/// subsequent call to `next` on the iterator translates to a blocking `stream.next()` call, using
/// the provided `task_executor`. Buffered streams allow concurrency in the form of prefetching,
/// because that initial call will attempt to populate the N buffer slots; every call to
/// `stream.next()` leaves an empty slot (out of N buffer slots) that the stream immediately
/// attempts to fill by launching another future that can make progress in the background while we
/// block on and consume each of the N-1 entries that precede it.
///
/// This is an internal utility for bridging object_store's async API to
/// Delta Kernel's synchronous handler traits.
pub(crate) fn stream_future_to_cancellable_iter<U: Send + 'static, E: executor::TaskExecutor>(
    task_executor: Arc<E>,
    stream_future: impl Future<Output = KernelResult<BoxStream<'static, KernelResult<U>>>>
    + Send
    + 'static,
    cancellation_token: Option<CancellationTokenRef>,
) -> KernelResult<Box<dyn KernelResultIterator<U>>> {
    let Some(token) = cancellation_token else {
        return Ok(Box::new(BlockingStreamIterator {
            stream: Some(task_executor.block_on(stream_future)?),
            task_executor,
        }));
    };
    // Race even the initial stream-producing future against cancellation.
    let stream = match block_on_or_cancelled(&task_executor, token.clone(), stream_future) {
        Some(result) => result?,
        None => return Err(KernelError::Cancelled),
    };
    Ok(Box::new(CancellableStreamIterator {
        stream: Some(stream),
        task_executor,
        token,
    }))
}

/// Blocks on `future`, racing it against `token`'s cancellation. Returns `Some(output)` if the
/// future completed first, or `None` if cancellation won. Fast-paths an already-cancelled token.
pub(crate) fn block_on_or_cancelled<T, E: executor::TaskExecutor>(
    task_executor: &Arc<E>,
    token: CancellationTokenRef,
    future: impl Future<Output = T> + Send + 'static,
) -> Option<T>
where
    T: Send + 'static,
{
    if token.is_cancelled() {
        return None;
    }
    task_executor.block_on(async move {
        let cancelled = token.cancelled_future();
        futures::pin_mut!(cancelled);
        match future::select(std::pin::pin!(future), cancelled).await {
            Either::Left((output, _)) => Some(output),
            Either::Right(((), _)) => None,
        }
    })
}

struct BlockingStreamIterator<T: Send + 'static, E: executor::TaskExecutor> {
    stream: Option<BoxStream<'static, T>>,
    task_executor: Arc<E>,
}

impl<T: Send + 'static, E: executor::TaskExecutor> Iterator for BlockingStreamIterator<T, E> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        // Move the stream into the future so we can block on it.
        let mut stream = self.stream.take()?;
        let (item, stream) = self
            .task_executor
            .block_on(async move { (stream.next().await, stream) });

        // We must not poll an exhausted stream after it returned None.
        if item.is_some() {
            self.stream = Some(stream);
        }

        item
    }
}

/// Cancellation-aware counterpart to [`BlockingStreamIterator`]: each `next()` races the blocking
/// `stream.next()` against the token and, once cancelled, drops the stream and yields exactly one
/// terminal `Err(KernelError::Cancelled)`.
struct CancellableStreamIterator<U: Send + 'static, E: executor::TaskExecutor> {
    stream: Option<BoxStream<'static, KernelResult<U>>>,
    task_executor: Arc<E>,
    token: CancellationTokenRef,
}

impl<U: Send + 'static, E: executor::TaskExecutor> Iterator for CancellableStreamIterator<U, E> {
    type Item = KernelResult<U>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut stream = self.stream.take()?;
        match block_on_or_cancelled(&self.task_executor, self.token.clone(), async move {
            let item = stream.next().await;
            (item, stream)
        }) {
            Some((item, stream)) => {
                // We must not poll an exhausted stream after it returned None.
                if item.is_some() {
                    self.stream = Some(stream);
                }
                item
            }
            // Cancelled: `stream` was moved into the (now-dropped) future, releasing buffered
            // work. Emit one terminal error; the taken `self.stream` stays `None`, fusing us.
            None => Some(Err(KernelError::Cancelled)),
        }
    }
}

const DEFAULT_BUFFER_SIZE: usize = 1000;
const DEFAULT_BATCH_SIZE: usize = 1000;

/// Default file-level readahead depth for JSON and Parquet handlers.
pub(crate) const DEFAULT_READ_BUFFER_SIZE: NonZero<usize> =
    NonZero::new(DEFAULT_BUFFER_SIZE).unwrap();
/// Default row batch size for JSON and Parquet read streams.
pub(crate) const DEFAULT_READ_BATCH_SIZE: NonZero<usize> =
    NonZero::new(DEFAULT_BATCH_SIZE).unwrap();

#[derive(Debug)]
pub struct DefaultEngine<E: TaskExecutor> {
    object_store: Arc<DynObjectStore>,
    task_executor: Arc<E>,
    storage: Arc<MeteredStorageHandler>,
    json: Arc<MeteredJsonHandler>,
    parquet: Arc<MeteredParquetHandler>,
    /// Concrete parquet handler retained so [`Self::write_parquet`] and
    /// [`Self::default_parquet_handler`] can reach the inherent `write_parquet_file`
    /// helper, which the [`ParquetHandler`] trait surface doesn't expose.
    raw_parquet: Arc<DefaultParquetHandler<E>>,
    evaluation: Arc<ArrowEvaluationHandler>,
}

/// Builder for creating [`DefaultEngine`] instances.
///
/// # Example
///
/// ```no_run
/// # use std::sync::Arc;
/// # use delta_kernel_default_engine::DefaultEngineBuilder;
/// # use delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
/// # use delta_kernel::object_store::local::LocalFileSystem;
/// // Build a DefaultEngine with default executor
/// let engine = DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
///     .build();
///
/// // Build with a custom executor
/// let engine = DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
///     .with_task_executor(Arc::new(TokioBackgroundExecutor::new()))
///     .build();
/// ```
#[derive(Debug)]
pub struct DefaultEngineBuilder<E> {
    object_store: Arc<DynObjectStore>,
    /// The state is either [`DefaultTaskExecutor`] or `Arc<E>` with a custom task executor.
    task_executor: E,
    /// Configuration shared by the I/O handlers.
    io_config: IoConfig,
}

/// Configuration for the default engine's metered handlers.
#[derive(Debug, Default)]
struct IoConfig {
    correlation_id: Option<Arc<str>>,
    /// Maximum number of files read concurrently (file-level readahead depth). See
    /// [`DefaultEngineBuilder::with_buffer_size`].
    buffer_size: Option<NonZero<usize>>,
    /// Maximum number of rows per yielded batch. See [`DefaultEngineBuilder::with_batch_size`].
    batch_size: Option<NonZero<usize>>,
}

/// Represents the default [`TaskExecutor`]. The executor is created lazily to avoid unnecessary
/// instantiations.
pub struct DefaultTaskExecutor;

impl DefaultEngineBuilder<DefaultTaskExecutor> {
    /// Create a new [`DefaultEngineBuilder`] instance with the default executor.
    pub fn new(object_store: Arc<DynObjectStore>) -> Self {
        Self {
            object_store,
            task_executor: DefaultTaskExecutor,
            io_config: IoConfig::default(),
        }
    }

    /// Build the [`DefaultEngine`] instance.
    pub fn build(self) -> DefaultEngine<executor::tokio::TokioBackgroundExecutor> {
        let task_executor = Arc::new(executor::tokio::TokioBackgroundExecutor::new());
        DefaultEngine::new_with_opts(self.object_store, task_executor, self.io_config)
    }
}

impl<E> DefaultEngineBuilder<E> {
    /// Set a caller identifier on this engine's storage, JSON and Parquet metric events.
    ///
    /// Every operation on this engine shares the identifier. To correlate a single request,
    /// use a request-scoped engine. An empty value clears the identifier. This does not set
    /// the correlation IDs of snapshot, scan or transaction builders.
    pub fn with_io_correlation_id(mut self, id: impl Into<Arc<str>>) -> Self {
        let id = id.into();
        self.io_config.correlation_id = (!id.is_empty()).then_some(id);
        self
    }

    /// Set a custom task executor for the engine.
    ///
    /// See [`executor::TaskExecutor`] for more details.
    pub fn with_task_executor<F: TaskExecutor>(
        self,
        task_executor: Arc<F>,
    ) -> DefaultEngineBuilder<Arc<F>> {
        DefaultEngineBuilder {
            object_store: self.object_store,
            task_executor,
            io_config: self.io_config,
        }
    }

    /// Set the maximum number of files read concurrently by the JSON and Parquet handlers in their
    /// `read_*_files` paths. This is the file-level I/O readahead depth: higher values overlap more
    /// object-store requests to hide latency, at the cost of more in-flight memory.
    ///
    /// Defaults to the handlers' built-in value when unset. JSON reads preserve input file order
    /// regardless of this value; Parquet reads may emit files in any order while preserving row
    /// order within each file.
    pub fn with_buffer_size(mut self, buffer_size: NonZero<usize>) -> Self {
        self.io_config.buffer_size = Some(buffer_size);
        self
    }

    /// Set the maximum number of rows per batch yielded by the JSON and Parquet handlers in their
    /// `read_*_files` paths.
    ///
    /// Defaults to the handlers' built-in value when unset. Overall read memory usage is roughly
    /// proportional to `buffer_size * batch_size`.
    pub fn with_batch_size(mut self, batch_size: NonZero<usize>) -> Self {
        self.io_config.batch_size = Some(batch_size);
        self
    }
}

impl<E: TaskExecutor> DefaultEngineBuilder<Arc<E>> {
    /// Build the [`DefaultEngine`] instance.
    pub fn build(self) -> DefaultEngine<E> {
        DefaultEngine::new_with_opts(self.object_store, self.task_executor, self.io_config)
    }
}

impl DefaultEngine<executor::tokio::TokioBackgroundExecutor> {
    /// Create a [`DefaultEngineBuilder`] for constructing a [`DefaultEngine`] with custom options.
    ///
    /// # Parameters
    ///
    /// - `object_store`: The object store to use.
    pub fn builder(object_store: Arc<DynObjectStore>) -> DefaultEngineBuilder<DefaultTaskExecutor> {
        DefaultEngineBuilder::new(object_store)
    }
}

impl<E: TaskExecutor> DefaultEngine<E> {
    fn new_with_opts(
        object_store: Arc<DynObjectStore>,
        task_executor: Arc<E>,
        io_config: IoConfig,
    ) -> Self {
        let raw_storage: Arc<dyn StorageHandler> = Arc::new(ObjectStoreStorageHandler::new(
            object_store.clone(),
            task_executor.clone(),
        ));

        let buffer_size = io_config.buffer_size.unwrap_or(DEFAULT_READ_BUFFER_SIZE);
        let batch_size = io_config.batch_size.unwrap_or(DEFAULT_READ_BATCH_SIZE);
        let json = DefaultJsonHandler::new(object_store.clone(), task_executor.clone())
            .with_buffer_size(buffer_size)
            .with_batch_size(batch_size);
        let parquet = DefaultParquetHandler::new(object_store.clone(), task_executor.clone())
            .with_buffer_size(buffer_size)
            .with_batch_size(batch_size);
        let raw_json: Arc<dyn JsonHandler> = Arc::new(json);
        let raw_parquet = Arc::new(parquet);
        let mut storage = MeteredStorageHandler::new(raw_storage);
        let mut json = MeteredJsonHandler::new(raw_json);
        let mut parquet = MeteredParquetHandler::new(raw_parquet.clone());
        if let Some(id) = io_config.correlation_id {
            storage = storage.with_correlation_id(id.clone());
            json = json.with_correlation_id(id.clone());
            parquet = parquet.with_correlation_id(id);
        }
        Self {
            storage: Arc::new(storage),
            json: Arc::new(json),
            parquet: Arc::new(parquet),
            raw_parquet,
            object_store,
            task_executor,
            evaluation: Arc::new(ArrowEvaluationHandler {}),
        }
    }

    /// Enter the runtime context of the executor associated with this engine.
    ///
    /// # Panics
    ///
    /// When calling `enter` multiple times, the returned guards **must** be dropped in the reverse
    /// order that they were acquired.  Failure to do so will result in a panic and possible memory
    /// leaks.
    pub fn enter(&self) -> <E as TaskExecutor>::Guard<'_> {
        self.task_executor.enter()
    }

    pub fn get_object_store_for_url(&self, _url: &Url) -> Option<Arc<DynObjectStore>> {
        Some(self.object_store.clone())
    }

    /// Returns the concrete [`DefaultParquetHandler`] for callers that need the inherent
    /// async `write_parquet_file` helper not exposed by the [`ParquetHandler`] trait.
    /// For the metered trait surface used by reads, use [`Self::parquet_handler`].
    ///
    /// TODO(#2701): lift the inherent helper onto [`DefaultEngine`] so this accessor
    /// (and the `raw_parquet` field) can be removed.
    pub fn default_parquet_handler(&self) -> Arc<DefaultParquetHandler<E>> {
        self.raw_parquet.clone()
    }

    /// Write `data` as a parquet file using the provided `write_context`.
    ///
    /// `data` must not contain partition columns. If the table materializes partition columns (e.g.
    /// `materializePartitionColumns` or `icebergCompatV3`), this function automatically inserts
    /// them into the data.
    ///
    /// The `write_context` validates and serializes partition values and builds the
    /// logical-to-physical transformation.
    pub async fn write_parquet(
        &self,
        data: &ArrowEngineData,
        write_context: &BoundWriteContext,
    ) -> KernelResult<Box<dyn EngineData>> {
        let transform = write_context.logical_to_physical();
        let input_schema = Schema::try_from_arrow(data.record_batch().schema())?;
        let output_schema = write_context.physical_data_schema();
        let logical_to_physical_expr = self.evaluation_handler().new_expression_evaluator(
            input_schema.into(),
            transform.clone(),
            output_schema.clone().into(),
        )?;
        let physical_data = logical_to_physical_expr.evaluate(data)?;
        self.raw_parquet
            .write_parquet_file(physical_data, write_context)
            .await
    }
}

/// Converts [`DataFileMetadata`] into Add action [`EngineData`] using the partition values and
/// table root from the provided [`BoundWriteContext`].
///
/// Paths in the returned Add action metadata are stored relative to the table root.
///
/// This is the public API for building Add action metadata from file write results. Custom
/// Arrow-based engines that write parquet files themselves (bypassing
/// [`DefaultEngine::write_parquet`]) should call this to produce the Add action metadata for
/// [`stage_file_additions`].
///
/// [`DataFileMetadata`]: parquet::DataFileMetadata
/// [`stage_file_additions`]: delta_kernel::transaction::Transaction::stage_file_additions
pub fn build_add_file_metadata(
    file_metadata: parquet::DataFileMetadata,
    write_context: &BoundWriteContext,
) -> KernelResult<Box<dyn EngineData>> {
    let add_path = write_context.resolve_file_path(file_metadata.location())?;
    file_metadata.as_record_batch(write_context.physical_partition_values(), &add_path)
}

impl<E: TaskExecutor> Engine for DefaultEngine<E> {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.evaluation.clone()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        self.storage.clone()
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.json.clone()
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        self.parquet.clone()
    }
}

trait UrlExt {
    // Check if a given url is a presigned url and can be used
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

#[cfg(test)]
mod tests {
    use delta_kernel::metrics::MetricEvent;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::schema::schema_ref;
    use rstest::rstest;
    use test_utils::engine_contract::test_arrow_engine;
    use test_utils::{CapturingReporter, install_thread_local_metrics_reporter};

    use super::*;

    #[test]
    fn test_default_engine() {
        let tmp = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(tmp.path()).unwrap();
        let object_store = Arc::new(LocalFileSystem::new());
        let engine = DefaultEngineBuilder::new(object_store).build();
        test_arrow_engine(&engine, &url);
    }

    #[test]
    fn test_default_engine_in_memory() {
        let url = Url::parse("memory:///").unwrap();
        let engine = DefaultEngineBuilder::new(Arc::new(InMemory::new())).build();
        test_arrow_engine(&engine, &url);
    }

    #[rstest]
    #[case::unset(&[], None)]
    #[case::set(&["req"], Some("req"))]
    #[case::empty(&[""], None)]
    #[case::clear(&["a", ""], None)]
    fn engine_io_correlation(#[case] ids: &[&str], #[case] expected: Option<&str>) {
        // GIVEN: a request-scoped engine configured through the public builder.
        let mut builder = DefaultEngineBuilder::new(Arc::new(InMemory::new()));
        for &id in ids {
            builder = builder.with_io_correlation_id(id);
        }
        let engine = builder.build();
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        // WHEN: a lookup fails and both format readers drop without consuming any files.
        let path = Url::parse("memory:///missing").unwrap();
        assert!(engine.storage_handler().head(&path).is_err());
        let schema = schema_ref! { nullable "x": INTEGER };
        drop(
            engine
                .json_handler()
                .read_json_files(&[], schema.clone(), None)
                .unwrap(),
        );
        drop(
            engine
                .parquet_handler()
                .read_parquet_files(&[], schema, None)
                .unwrap(),
        );

        // THEN: all three handlers report the final builder setting.
        let events = reporter.events();
        assert!(matches!(
            events.as_slice(),
            [
                MetricEvent::StorageHeadCompleted(_),
                MetricEvent::JsonReadCompleted(_),
                MetricEvent::ParquetReadCompleted(_)
            ]
        ));
        for event in events {
            assert_eq!(event.context().correlation_id.as_deref(), expected);
        }
    }

    #[test]
    fn test_default_engine_builder_new_and_build() {
        let tmp = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(tmp.path()).unwrap();
        let object_store = Arc::new(LocalFileSystem::new());
        let engine = DefaultEngineBuilder::new(object_store).build();
        test_arrow_engine(&engine, &url);
    }

    #[test]
    fn test_default_engine_builder_with_custom_executor() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(tmp.path()).unwrap();
        let object_store = Arc::new(LocalFileSystem::new());
        let executor = Arc::new(executor::tokio::TokioMultiThreadExecutor::new(
            rt.handle().clone(),
        ));
        let engine = DefaultEngineBuilder::new(object_store)
            .with_task_executor(executor)
            .build();
        test_arrow_engine(&engine, &url);
    }

    #[test]
    fn test_default_engine_builder_method() {
        let tmp = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(tmp.path()).unwrap();
        let object_store = Arc::new(LocalFileSystem::new());
        let engine = DefaultEngine::builder(object_store).build();
        test_arrow_engine(&engine, &url);
    }

    #[test]
    fn test_default_engine_builder_all_options() {
        let tmp = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(tmp.path()).unwrap();
        let object_store = Arc::new(LocalFileSystem::new());
        let executor = Arc::new(executor::tokio::TokioBackgroundExecutor::new());
        let engine = DefaultEngineBuilder::new(object_store)
            .with_task_executor(executor)
            .with_buffer_size(NonZero::new(4).unwrap())
            .with_batch_size(NonZero::new(8).unwrap())
            .build();
        test_arrow_engine(&engine, &url);
    }

    #[test]
    fn test_pre_signed_url() {
        let url = Url::parse("https://example.com?X-Amz-Signature=foo").unwrap();
        assert!(url.is_presigned());

        let url = Url::parse("https://example.com?sp=foo").unwrap();
        assert!(url.is_presigned());

        let url = Url::parse("https://example.com?X-Goog-Credential=foo").unwrap();
        assert!(url.is_presigned());

        let url = Url::parse("https://example.com?X-OSS-Credential=foo").unwrap();
        assert!(url.is_presigned());

        let url =
            Url::parse("https://example.com?X-Databricks-TTL=3599545&X-Databricks-Signature=bar")
                .unwrap();
        assert!(url.is_presigned());

        // assert that query keys are case insensitive
        let url = Url::parse("https://example.com?x-gooG-credenTIAL=foo").unwrap();
        assert!(url.is_presigned());

        let url = Url::parse("https://example.com?x-oss-CREDENTIAL=foo").unwrap();
        assert!(url.is_presigned());

        let url = Url::parse("https://example.com").unwrap();
        assert!(!url.is_presigned());
    }

    // `block_on_or_cancelled` must return `None` (cancel won the race) when the future never
    // completes on its own and the token fires while it is pending -- the `Either::Right` arm
    // that the pre-cancelled fast-path never exercises.
    #[test]
    fn block_on_or_cancelled_none_when_cancel_wins_race() {
        let executor = Arc::new(executor::tokio::TokioBackgroundExecutor::new());
        let token = Arc::new(test_utils::TestCancellationToken::default());
        let ct: CancellationTokenRef = token.clone();

        // Fire cancellation shortly after the block begins; the only way out is the cancel arm.
        let firing = token.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            firing.cancel();
        });

        let out: Option<i32> = block_on_or_cancelled(&executor, ct, std::future::pending::<i32>());
        assert!(out.is_none(), "cancel must win the select and yield None");
    }

    // A stream that yields two items then blocks forever is cancelled mid-stream: the iterator
    // yields the ready items, then exactly one `Err(Cancelled)`, then fuses.
    #[test]
    fn cancellable_stream_iterator_cancels_mid_stream_then_fuses() {
        use futures::stream;

        let executor = Arc::new(executor::tokio::TokioBackgroundExecutor::new());
        let token = Arc::new(test_utils::TestCancellationToken::default());
        let ct: CancellationTokenRef = token.clone();

        // 0, 1, then a pending tail that never resolves on its own.
        let make_stream = async move {
            let head = stream::iter(vec![Ok(0i32), Ok(1i32)]);
            let tail = stream::once(std::future::pending::<KernelResult<i32>>());
            Ok(head.chain(tail).boxed())
        };
        let mut iter = stream_future_to_cancellable_iter(executor, make_stream, Some(ct)).unwrap();

        assert!(matches!(iter.next(), Some(Ok(0))));
        assert!(matches!(iter.next(), Some(Ok(1))));

        let firing = token.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            firing.cancel();
        });

        assert!(matches!(iter.next(), Some(Err(KernelError::Cancelled))));
        assert!(
            iter.next().is_none(),
            "iterator must fuse after cancellation"
        );
    }
}
