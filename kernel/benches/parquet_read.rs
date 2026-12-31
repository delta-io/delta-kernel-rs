//! Compare exact reads with pruning and connector-side filtering on an in-memory object store.
//! Run `cargo bench -p delta_kernel --features arrow-60 --bench parquet_read`.
//! Each case also reports bytes returned by the store and peak heap growth during one untimed
//! read. This excludes file creation and DV loading and approximates memory use across all threads.

use std::fmt;
use std::hint::black_box;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::actions::deletion_vector_writer::{
    KernelDeletionVector, StreamingDeletionVectorWriter,
};
use delta_kernel::arrow::array::{ArrayRef, BooleanArray, Int32Array, RecordBatch, StringArray};
use delta_kernel::arrow::compute::{concat_batches, filter_record_batch};
use delta_kernel::engine::arrow_expression::evaluate_expression::evaluate_predicate;
use delta_kernel::expressions::{col, lit};
use delta_kernel::object_store::memory::InMemory;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use delta_kernel::parquet::file::properties::WriterProperties;
use delta_kernel::scan::state::DvInfo;
use delta_kernel::schema::{SchemaRef, schema_ref};
use delta_kernel::{Engine, FileMeta, ParquetHandler, ParquetReadOptions};
use futures::stream::BoxStream;
use peak_alloc::PeakAlloc;
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::{into_record_batch, record_batch_to_bytes_with_props};
use url::Url;

#[global_allocator]
static HEAP: PeakAlloc = PeakAlloc;

const GROUP: usize = 4096;
const ROWS: usize = 16 * GROUP;

#[derive(Debug, Clone, Copy)]
enum Case {
    Clustered,
    Scattered,
    FooterPruning,
    DeletedGroups,
    DeletedAlternatingRows,
    FilteredShard,
}

fn parquet_read(c: &mut Criterion) {
    let mut group = c.benchmark_group("parquet_read");
    for case in [
        Case::Clustered,
        Case::Scattered,
        Case::FooterPruning,
        Case::DeletedGroups,
        Case::DeletedAlternatingRows,
        Case::FilteredShard,
    ] {
        let input = Input::new(case);
        let collect = |pushdown| {
            let mut batches = Vec::new();
            input.read(pushdown, |batch| batches.push(batch));
            concat_batches(&batches[0].schema(), &batches).unwrap()
        };
        assert_eq!(
            collect(false /* pushdown */),
            collect(true /* pushdown */),
            "{case:?}"
        );

        for (name, pushdown) in [("connector", false), ("exact", true)] {
            let read = || input.read(pushdown, |batch| drop(black_box(batch)));
            let mut ran = false;
            group.bench_function(format!("{case:?}/{name}"), |b| {
                ran = true;
                b.iter(read);
            });
            if !ran {
                continue;
            }

            input.store.bytes.store(0, Ordering::Relaxed);
            let baseline = HEAP.current_usage();
            HEAP.reset_peak_usage();
            read();
            let peak = HEAP.peak_usage().saturating_sub(baseline);
            let bytes = input.store.bytes.load(Ordering::Relaxed);
            eprintln!("{case:?}/{name} fetched={bytes} bytes, peak heap growth={peak} bytes");
        }
    }
}

struct Input {
    store: Arc<CountingStore>,
    handler: Arc<dyn ParquetHandler>,
    file: FileMeta,
    schema: SchemaRef,
    options: ParquetReadOptions,
    keep: Option<BooleanArray>,
}

impl Input {
    fn new(case: Case) -> Self {
        // Nonmatching groups span [0, 2] so min/max cannot rule out x = 1, except in
        // FooterPruning. Clustered and Scattered have the same number of matches.
        let x = Int32Array::from_iter_values((0..ROWS).map(|i| match case {
            Case::Scattered | Case::FilteredShard => i32::from(i % 16 == 0),
            Case::FooterPruning => i32::from(i < GROUP),
            _ if i < GROUP => 1,
            _ => 2 * (i % 2) as i32,
        }));
        let payload = StringArray::from_iter_values((0..ROWS).map(|i| format!("{i:064}")));
        let batch = RecordBatch::try_from_iter([
            ("x", Arc::new(x) as ArrayRef),
            ("payload", Arc::new(payload)),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(GROUP))
            .set_dictionary_enabled(false)
            .build();
        let data = record_batch_to_bytes_with_props(&batch, props);
        let root = Url::parse("memory:///").unwrap();
        let file = FileMeta::new(
            root.join("data.parquet").unwrap(),
            0, /* last_modified */
            data.len() as u64,
        );
        let store = Arc::new(CountingStore::default());
        futures::executor::block_on(store.put(&Path::from("data.parquet"), data.into())).unwrap();
        let engine = DefaultEngineBuilder::new(store.clone()).build();
        let dv = deletion_vector(case, &store, &root);
        let output = schema_ref! { nullable "payload": STRING };
        let mut options = ParquetReadOptions::default().with_output_schema(output.clone());
        let schema = if let Some(selection) = dv.get_file_row_selection(&engine, &root).unwrap() {
            options = options.with_row_selection(selection);
            output
        } else {
            options = options.with_row_filter(Arc::new(col!("x").eq(lit(1i32))));
            schema_ref! { nullable "x": INTEGER, nullable "payload": STRING }
        };
        if let Case::FilteredShard = case {
            options = options.with_result_offset(2048).with_result_limit(512);
        }
        let keep = dv
            .get_selection_vector(&engine, &root)
            .unwrap()
            .map(|mut mask| {
                mask.resize(ROWS, true /* keep live tail */);
                BooleanArray::from(mask)
            });
        Self {
            store,
            handler: engine.parquet_handler(),
            file,
            schema,
            options,
            keep,
        }
    }

    fn read(&self, pushdown: bool, mut consume: impl FnMut(RecordBatch)) {
        if pushdown {
            let batches = self
                .handler
                .read_parquet_file_with_options(
                    &self.file,
                    self.schema.clone(),
                    self.options.clone(),
                )
                .unwrap();
            for batch in batches {
                consume(into_record_batch(batch.unwrap()));
            }
            return;
        }

        let predicate = self.options.row_filter();
        let batches = self
            .handler
            .read_parquet_files(
                std::slice::from_ref(&self.file),
                self.schema.clone(),
                predicate.cloned(),
            )
            .unwrap();
        let mut position = 0;
        let mut skip = self.options.result_offset() as usize;
        let mut remaining = self.options.result_limit().unwrap_or(u64::MAX) as usize;
        for batch in batches {
            let batch = into_record_batch(batch.unwrap());
            let (payload, mask) = if let Some(keep) = &self.keep {
                let mask = keep.slice(position, batch.num_rows());
                position += batch.num_rows();
                (batch, mask)
            } else {
                let mask =
                    evaluate_predicate(predicate.unwrap(), &batch, false /* inverted */).unwrap();
                (batch.project(&[1]).unwrap(), mask)
            };
            let filtered = filter_record_batch(&payload, &mask).unwrap();
            let start = skip.min(filtered.num_rows());
            skip -= start;
            let count = remaining.min(filtered.num_rows() - start);
            if count > 0 {
                consume(filtered.slice(start, count));
                remaining -= count;
            }
            if remaining == 0 {
                break;
            }
        }
    }
}

fn deletion_vector(case: Case, store: &CountingStore, root: &Url) -> DvInfo {
    let mut dv = KernelDeletionVector::new();
    let rows = ROWS as u64;
    match case {
        Case::DeletedGroups => dv.add_deleted_row_indexes(rows / 2..rows),
        Case::DeletedAlternatingRows => dv.add_deleted_row_indexes((1..rows).step_by(2)),
        _ => return DvInfo::default(),
    }
    let mut data = Vec::new();
    let mut writer = StreamingDeletionVectorWriter::new(&mut data);
    let result = writer.write_deletion_vector(dv).unwrap();
    writer.finalize().unwrap();
    futures::executor::block_on(store.put(&Path::from("dv.bin"), data.into())).unwrap();
    DeletionVectorDescriptor::try_new(
        DeletionVectorStorageType::PersistedAbsolute,
        root.join("dv.bin").unwrap(),
        Some(result.offset),
        result.size_in_bytes,
        result.cardinality,
    )
    .unwrap()
    .into()
}

// Parquet fetches the footer and column chunks through different object store methods.
#[derive(Debug, Default)]
struct CountingStore {
    inner: InMemory,
    bytes: AtomicU64,
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let result = self.inner.get_opts(path, opts).await?;
        self.bytes
            .fetch_add(result.range.end - result.range.start, Ordering::Relaxed);
        Ok(result)
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let chunks = self.inner.get_ranges(path, ranges).await?;
        self.bytes.fetch_add(
            chunks.iter().map(|b| b.len() as u64).sum(),
            Ordering::Relaxed,
        );
        Ok(chunks)
    }

    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(path, data, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(paths)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

criterion_group!(benches, parquet_read);
criterion_main!(benches);
