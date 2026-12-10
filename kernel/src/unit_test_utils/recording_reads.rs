//! Recording handlers for tests across adapter and snapshot read paths.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use url::Url;

use super::TestCancellationToken;
use crate::engine::DelegatingEngine;
use crate::engine::sync::SyncEngine;
use crate::{
    CancellationTokenRef, Engine, EngineData, FileDataReadResultIterator, FileMeta, FileSize,
    FileSlice, FilteredEngineData, JsonHandler, KernelError, KernelResult, KernelResultIterator,
    ParquetFooter, ParquetHandler, ParquetReadOptions, PredicateRef, SchemaRef, StorageHandler,
};

/// Read boundary observed by the recording handlers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Read {
    List,
    Hint,
    Crc,
    Json,
    Parquet,
    Footer,
}

/// Records read scopes, with optional byte-read overrides and JSON stream transforms.
pub(crate) struct RecordingReads {
    /// Engine supplying fixture data and delegated operations.
    pub(crate) inner: Arc<dyn Engine>,
    /// Token cancelled by the configured read trigger.
    pub(crate) token: Arc<TestCancellationToken>,
    /// Expected token identity or absence at each read boundary.
    pub(crate) expected_token: Option<CancellationTokenRef>,
    /// Read boundary that triggers cancellation, when configured.
    pub(crate) cancel_on: Option<Read>,
    /// Time spent at the read boundary before triggering cancellation.
    pub(crate) cancel_delay: Duration,
    /// Cancels the test token after each JSON iterator item.
    pub(crate) cancel_json_after_batch: bool,
    /// Overrides byte reads after recording; only valid for reads without a cancellation token.
    pub(crate) override_byte_reads: Option<Box<ByteReadOverride>>,
    /// Transforms the delegated JSON stream, for example to inject empty batches or errors.
    pub(crate) transform_json_batches: Option<Box<JsonBatchTransform>>,
    /// Read boundaries observed in call order.
    pub(crate) events: Mutex<Vec<Read>>,
    /// Whole-file hints observed on Parquet reads.
    pub(crate) parquet_whole_file_hints: Mutex<Vec<bool>>,
}

type ByteReadOverride =
    dyn Fn(Vec<FileSlice>) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> + Send + Sync;

type JsonBatchTransform = dyn Fn(SchemaRef, FileDataReadResultIterator) -> KernelResult<FileDataReadResultIterator>
    + Send
    + Sync;

impl RecordingReads {
    /// Creates a recorder that can cancel at a selected read boundary.
    pub(crate) fn new(cancel_on: Option<Read>) -> Arc<Self> {
        let token = Arc::new(TestCancellationToken::default());
        Arc::new(Self {
            inner: Arc::new(SyncEngine::new()),
            expected_token: Some(token.clone()),
            token,
            cancel_on,
            cancel_delay: Duration::ZERO,
            cancel_json_after_batch: false,
            override_byte_reads: None,
            transform_json_batches: None,
            events: Mutex::new(Vec::new()),
            parquet_whole_file_hints: Mutex::new(Vec::new()),
        })
    }

    /// Builds an engine that records reads through handler-based replay.
    pub(crate) fn engine(self: &Arc<Self>) -> DelegatingEngine {
        let engine = DelegatingEngine::new(self.inner.clone())
            .with_storage_handler(self.clone())
            .with_json_handler(self.clone())
            .with_parquet_handler(self.clone());
        #[cfg(feature = "declarative-plans")]
        let engine = engine.without_plan_executor();
        engine
    }

    /// Verifies token identity, records the read, and applies its cancellation trigger.
    fn record(&self, read: Read, token: &Option<CancellationTokenRef>) -> KernelResult<()> {
        match (token, &self.expected_token) {
            (Some(token), Some(expected)) => assert!(Arc::ptr_eq(token, expected)),
            (None, None) => {}
            _ => panic!("missing or replaced token on {read:?}"),
        }
        self.events.lock().unwrap().push(read);
        if self.cancel_on == Some(read) {
            std::thread::sleep(self.cancel_delay);
            self.token.cancel();
            if token.is_none() {
                return Err(KernelError::Cancelled);
            }
        }
        Ok(())
    }
}

/// Routes plain reads through the recorder without supplying a cancellation token.
macro_rules! plain_reads {
    ($(
        $(#[$doc:meta])*
        fn $plain:ident, $cancellable:ident($($arg:ident: $ty:ty),* $(,)?) -> $result:ty;
    )*) => {$(
        $(#[$doc])*
        fn $plain(&self, $($arg: $ty),*) -> $result {
            self.$cancellable($($arg,)* None)
        }
    )*};
}

impl StorageHandler for RecordingReads {
    plain_reads! {
        /// Records a listing request.
        fn list_from, list_from_with_cancellation(path: &Url, end: Option<&Url>)
            -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>>;

        /// Records an unscoped byte-range read.
        fn read_files, read_files_with_cancellation(files: Vec<FileSlice>)
            -> KernelResult<Box<dyn KernelResultIterator<Bytes>>>;
    }

    fn list_from_with_cancellation(
        &self,
        path: &Url,
        end: Option<&Url>,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.record(Read::List, &token)?;
        self.inner
            .storage_handler()
            .list_from_with_cancellation(path, end, token)
    }

    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        let read = if files.iter().any(|(url, _)| url.path().ends_with(".crc")) {
            Read::Crc
        } else {
            Read::Hint
        };
        self.record(read, &token)?;
        if let Some(read) = &self.override_byte_reads {
            assert!(
                token.is_none(),
                "byte-read overrides require an unscoped read"
            );
            return read(files);
        }
        self.inner
            .storage_handler()
            .read_files_with_cancellation(files, token)
    }

    fn read_small_file_with_cancellation(
        &self,
        file: FileSlice,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<Bytes> {
        let read = if file.0.path().ends_with(".crc") {
            Read::Crc
        } else {
            Read::Hint
        };
        self.record(read, &token)?;
        self.inner
            .storage_handler()
            .read_small_file_with_cancellation(file, token)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.inner.storage_handler().put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.inner.storage_handler().head(path)
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.storage_handler().delete(path)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.inner.storage_handler().copy_atomic(src, dest)
    }
}

impl JsonHandler for RecordingReads {
    plain_reads! {
        /// Records an unscoped JSON read.
        fn read_json_files, read_json_files_with_cancellation(
            files: &[FileMeta], schema: SchemaRef, predicate: Option<PredicateRef>,
        ) -> KernelResult<FileDataReadResultIterator>;
    }

    fn read_json_files_with_cancellation(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        if !files.is_empty() {
            self.record(Read::Json, &token)?;
        }
        let batches = self
            .inner
            .json_handler()
            .read_json_files_with_cancellation(files, schema.clone(), predicate, token)?;
        let batches = match &self.transform_json_batches {
            Some(transform) => transform(schema, batches)?,
            None => batches,
        };
        if self.cancel_json_after_batch {
            let token = self.token.clone();
            Ok(Box::new(batches.inspect(move |_| token.cancel())))
        } else {
            Ok(batches)
        }
    }

    fn parse_json(
        &self,
        data: Box<dyn EngineData>,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.inner.json_handler().parse_json(data, schema)
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize> {
        self.inner
            .json_handler()
            .write_json_file(path, data, overwrite)
    }
}

impl ParquetHandler for RecordingReads {
    plain_reads! {
        /// Records an unscoped Parquet read.
        fn read_parquet_files, read_parquet_files_with_cancellation(
            files: &[FileMeta], schema: SchemaRef, predicate: Option<PredicateRef>,
        ) -> KernelResult<FileDataReadResultIterator>;

        /// Records an unscoped Parquet footer read.
        fn read_parquet_footer, read_parquet_footer_with_cancellation(file: &FileMeta)
            -> KernelResult<ParquetFooter>;
    }

    fn read_parquet_files_with_cancellation(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.record(Read::Parquet, &token)?;
        self.inner
            .parquet_handler()
            .read_parquet_files_with_cancellation(files, schema, predicate, token)
    }

    fn read_parquet_files_with_options(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
        options: ParquetReadOptions,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.record(Read::Parquet, &options.cancellation_token)?;
        self.parquet_whole_file_hints
            .lock()
            .unwrap()
            .push(options.read_whole_file);
        self.inner
            .parquet_handler()
            .read_parquet_files_with_options(files, schema, predicate, options)
    }

    fn read_parquet_footer_with_cancellation(
        &self,
        file: &FileMeta,
        token: Option<CancellationTokenRef>,
    ) -> KernelResult<ParquetFooter> {
        self.record(Read::Footer, &token)?;
        self.inner
            .parquet_handler()
            .read_parquet_footer_with_cancellation(file, token)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        self.inner
            .parquet_handler()
            .write_parquet_file(location, data)
    }
}
