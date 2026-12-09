//! Benchmark for parquet read planning (`parquet_read_plan`) with a wide schema.
//!
//! Read planning runs once for every parquet file read, so its per-field cost multiplies across
//! all files in a scan. This benchmark plans reads for a wide, all-plain-column schema (the
//! common case for data reads) to catch per-field regressions in that path.
//!
//! You can run this benchmark with `cargo bench --bench read_plan_bench`.
//!
//! To compare your changes vs. latest main, you can:
//! ```bash
//! # checkout baseline branch (upstream/main) and save as baseline
//! git checkout main # or upstream/main, another branch, etc.
//! cargo bench --bench read_plan_bench -- --save-baseline main
//!
//! # switch back to your changes, and compare against baseline
//! git checkout your-branch
//! cargo bench --bench read_plan_bench -- --baseline main
//! ```

use std::hint::black_box;
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use delta_kernel::arrow::array::Int64Array;
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::engine::arrow_utils::parquet_read_plan;
use delta_kernel::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use delta_kernel::parquet::arrow::arrow_writer::ArrowWriter;
use delta_kernel::schema::{DataType, SchemaRef, StructField, StructType};

/// Number of columns in the planned schema. Wide reads (hundreds of columns) are where per-field
/// planning costs dominate.
const NUM_COLUMNS: usize = 150;
const NUM_ROWS: usize = 8;

static REQUESTED_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    let fields =
        (0..NUM_COLUMNS).map(|i| StructField::nullable(format!("c{i:03}"), DataType::LONG));
    Arc::new(StructType::try_new(fields).unwrap())
});

/// The metadata of an in-memory parquet file whose schema matches [`REQUESTED_SCHEMA`].
static FILE_METADATA: LazyLock<ArrowReaderMetadata> = LazyLock::new(|| {
    let arrow_schema = Arc::new(ArrowSchema::new(
        (0..NUM_COLUMNS)
            .map(|i| ArrowField::new(format!("c{i:03}"), ArrowDataType::Int64, true))
            .collect::<Vec<_>>(),
    ));
    let columns: Vec<_> = (0..NUM_COLUMNS)
        .map(|_| Arc::new(Int64Array::from(vec![0i64; NUM_ROWS])) as _)
        .collect();
    let batch = RecordBatch::try_new(arrow_schema.clone(), columns).unwrap();

    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, arrow_schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    // Mirror the engine's reader options so the file schema is resolved the same way
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    ArrowReaderMetadata::load(&Bytes::from(buffer), options).unwrap()
});

fn read_plan_benchmark(c: &mut Criterion) {
    c.bench_function("parquet_read_plan_150_cols", |b| {
        b.iter(|| {
            let (reorder, mask) =
                parquet_read_plan(black_box(&REQUESTED_SCHEMA), black_box(&FILE_METADATA)).unwrap();
            black_box((reorder, mask))
        })
    });
}

criterion_group!(benches, read_plan_benchmark);
criterion_main!(benches);
