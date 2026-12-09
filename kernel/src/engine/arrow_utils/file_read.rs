//! Format readers over caller-provided bytes.

use std::io::{BufReader, Cursor};
use std::sync::Arc;

use bytes::Bytes;

#[cfg(feature = "declarative-plans")]
use crate::KernelError;
#[cfg(feature = "declarative-plans")]
use crate::arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
#[cfg(any(test, feature = "declarative-plans"))]
use crate::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use crate::arrow::json::ReaderBuilder;
use crate::engine::arrow_conversion::TryFromArrow as _;
use crate::engine::arrow_data::ArrowEngineData;
#[cfg(any(test, feature = "declarative-plans"))]
use crate::engine::arrow_utils::ReorderIndex;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_utils::coerce_columns_to_schema;
use crate::engine::arrow_utils::{
    RowIndexBuilder, build_json_reorder_indices, fixup_json_read, fixup_parquet_read,
    json_arrow_schema, ordering_needs_row_indexes, parquet_read_plan,
};
use crate::engine::parquet_row_group_skipping::ParquetRowGroupSkipping;
use crate::engine::reader_options;
#[cfg(feature = "declarative-plans")]
use crate::expressions::Scalar;
use crate::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use crate::parquet::file::reader::ChunkReader;
use crate::schema::{SchemaRef, StructType};
use crate::utils::FoldWithOption as _;
use crate::{KernelResult, KernelResultIterator, ParquetFooter, PredicateRef};

#[cfg(any(test, feature = "declarative-plans"))]
mod json_projection;

/// Reads JSON batches with projected fields and file metadata columns restored.
#[cfg(any(test, all(feature = "test-utils", feature = "default-engine-base")))]
pub(crate) fn json_batches(
    data: Bytes,
    schema: SchemaRef,
    _predicate: Option<PredicateRef>,
    file_location: String,
) -> KernelResult<impl KernelResultIterator<ArrowEngineData>> {
    let json_schema = Arc::new(json_arrow_schema(&schema)?);
    let reorder_indices = build_json_reorder_indices(&schema)?;
    let json = ReaderBuilder::new(json_schema)
        .with_coerce_primitive(true)
        .build(BufReader::new(Cursor::new(data)))?
        .map(move |data| fixup_json_read(data?, &reorder_indices, &file_location));
    Ok(json)
}

/// Reuses the file-invariant Arrow schema and column fixups within one JSON scan.
#[cfg(any(test, feature = "declarative-plans"))]
pub(crate) struct JsonReadContext {
    schema: ArrowSchemaRef,
    empty_object: Option<crate::arrow::array::RecordBatch>,
    reorder_indices: Arc<Vec<ReorderIndex>>,
}

#[cfg(any(test, feature = "declarative-plans"))]
impl JsonReadContext {
    /// Prepares decoding metadata for a fixed requested schema.
    pub(crate) fn try_new(schema: &StructType) -> KernelResult<Self> {
        Ok(Self {
            schema: Arc::new(json_arrow_schema(schema)?),
            empty_object: None,
            reorder_indices: Arc::new(build_json_reorder_indices(schema)?),
        })
    }

    /// Reads one file while retaining its own bytes, file attribution, and decoder state.
    pub(crate) fn read_file(
        &mut self,
        data: Bytes,
        file_location: String,
    ) -> KernelResult<impl KernelResultIterator<ArrowEngineData> + use<>> {
        if json_projection::single_unprojected_row(&data, self.schema.fields()) {
            // Decode the equivalent empty object once. File metadata columns are
            // restored separately on each use, including the current file path.
            let batch = match &self.empty_object {
                Some(batch) => batch.clone(),
                None => {
                    let mut reader = ReaderBuilder::new(self.schema.clone())
                        .with_coerce_primitive(true)
                        .build(b"{}".as_slice())?;
                    if let Some(Ok(batch)) = reader.next() {
                        self.empty_object.insert(batch).clone()
                    } else {
                        return Ok(itertools::Either::Right(
                            self.read_stream(BufReader::new(Cursor::new(data)), file_location)?,
                        ));
                    }
                }
            };
            return Ok(itertools::Either::Left(std::iter::once(fixup_json_read(
                batch,
                &self.reorder_indices,
                &file_location,
            ))));
        }
        let data = json_projection::project(&data, self.schema.fields())
            .map(Bytes::from)
            .unwrap_or(data);
        Ok(itertools::Either::Right(self.read_stream(
            BufReader::new(Cursor::new(data)),
            file_location,
        )?))
    }

    pub(crate) fn read_stream<R: std::io::BufRead + Send + 'static>(
        &self,
        stream: R,
        file_location: String,
    ) -> KernelResult<impl KernelResultIterator<ArrowEngineData> + use<R>> {
        let reorder_indices = self.reorder_indices.clone();
        let reader = ReaderBuilder::new(self.schema.clone())
            .with_coerce_primitive(true)
            .build(stream)?
            .map(move |batch| fixup_json_read(batch?, &reorder_indices, &file_location));
        Ok(reader)
    }
}

/// Restores file constants and reconciles nested Arrow field names with the scan schema.
#[cfg(feature = "declarative-plans")]
pub(crate) fn scan_batch(
    batch: RecordBatch,
    schema: &SchemaRef,
    file_constant_columns: &[String],
    constants: &[Scalar],
    output_schema: &ArrowSchemaRef,
) -> KernelResult<RecordBatch> {
    let row_count = batch.num_rows();
    let columns = splice_file_constants(batch, schema, file_constant_columns, constants)?;
    let columns = coerce_columns_to_schema(columns, output_schema)?;
    Ok(RecordBatch::try_new_with_options(
        output_schema.clone(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

/// Builds output columns in `schema` order: each column named in `file_constant_columns` is
/// broadcast from `constants` (at the matching slot), and every other column is drained in turn
/// from `batch`, which holds exactly the non-constant columns in schema order.
#[cfg(feature = "declarative-plans")]
fn splice_file_constants(
    batch: RecordBatch,
    schema: &SchemaRef,
    file_constant_columns: &[String],
    constants: &[Scalar],
) -> KernelResult<Vec<ArrayRef>> {
    let (_, read_columns, rows) = batch.into_parts();
    let mut read_columns = read_columns.into_iter();
    schema
        .fields()
        .map(
            |field| match file_constant_columns.iter().position(|c| c == field.name()) {
                Some(slot) => constants
                    .get(slot)
                    .ok_or_else(|| KernelError::generic("scan file is missing a constant value"))?
                    .to_array(rows),
                None => read_columns.next().ok_or_else(|| {
                    KernelError::generic("scan output has fewer columns than schema")
                }),
            },
        )
        .collect()
}

/// Reads Parquet bytes using the same projection and row-index fixups as the synchronous engine.
pub(crate) fn parquet_batches<T: ChunkReader + 'static>(
    data: T,
    schema: SchemaRef,
    predicate: Option<PredicateRef>,
    file_location: String,
) -> KernelResult<impl KernelResultIterator<ArrowEngineData>> {
    let metadata = ArrowReaderMetadata::load(&data, reader_options())?;
    let (requested_ordering, mask) = parquet_read_plan(&schema, &metadata)?;

    let mut row_indexes = ordering_needs_row_indexes(&requested_ordering)
        .then(|| RowIndexBuilder::new(metadata.metadata().row_groups()));

    let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(data, metadata)
        .fold_with(mask, ParquetRecordBatchReaderBuilder::with_projection)
        .fold_with(predicate, |builder, predicate| {
            builder.with_row_group_filter(predicate.as_ref(), row_indexes.as_mut())
        });

    let mut row_indexes = row_indexes.map(|rb| rb.build()).transpose()?;
    let stream = builder.build()?;
    Ok(stream.map(move |rbr| {
        fixup_parquet_read(
            rbr?,
            &requested_ordering,
            row_indexes.as_mut(),
            Some(&file_location),
            Some(&schema),
        )
    }))
}

/// Reads the Kernel schema from Parquet metadata, ignoring embedded Arrow schema metadata.
pub(crate) fn parquet_footer(data: impl ChunkReader) -> KernelResult<ParquetFooter> {
    let metadata = ArrowReaderMetadata::load(&data, reader_options())?;
    let schema = Arc::new(StructType::try_from_arrow(metadata.schema().as_ref())?);
    Ok(ParquetFooter { schema })
}
