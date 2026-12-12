//! A synchronous [`PlanExecutor`] for tests, backed by the sync storage helpers.
//!
//! The query path evaluates a [`Plan`] eagerly, materializing every node's output in full before
//! its consumers run. Streaming is not needed because this executor only serves tests, which never
//! approach memory limits.
//
// TODO: The `IoOperation` paths will eventually be used to replace SyncEngine with an
// PlanBasedEngine (backed by this PlanExecutor)

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use itertools::Itertools;

use super::aggs::eval_aggregate;
use super::inner_join::eval_inner_join;
use super::json::try_create_from_json;
use super::parquet::{parquet_footer, try_create_from_parquet};
use super::prefix_sum::eval_prefix_sum;
use super::storage::SyncStorageHandler;
use super::{put_bytes, read_files_arrow};
use crate::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, ListArray, RecordBatch, StringArray,
};
use crate::arrow::compute::filter_record_batch;
use crate::arrow::datatypes::Schema as ArrowSchema;
use crate::arrow::row::{OwnedRow, RowConverter, SortField};
use crate::engine::arrow_conversion::{TryFromArrow as _, TryIntoArrow as _};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::arrow_expression::evaluate_expression::extract_column_ref;
use crate::engine::arrow_expression::{ArrowEvaluationHandler, extract_column};
use crate::engine::arrow_utils::{
    coerce_columns_to_schema, fix_record_batch_nested_null_masks, to_json_bytes, to_parquet_bytes,
    validate_file_values_for_write,
};
use crate::engine::data_file_writer_options;
use crate::expressions::{ArrayData, ColumnName, PredicateRef, Scalar};
use crate::file_uri::resolve_file_uri;
use crate::object_store::DynObjectStore;
use crate::parquet::arrow::arrow_writer::ArrowWriterOptions;
use crate::parquet::basic::Compression;
use crate::parquet::file::properties::{WriterProperties, WriterVersion};
use crate::plans::ir::nodes::{
    Aggregate, DynamicScan, FILE_META_SCHEMA, FileType, Operator, ParquetDataPageFormat, Project,
    RelationId, RelationRef, ScanFile, ScanJson, ScanParquet, SemiJoin, StatsAgg, Values,
    WriteJson, WriteMultiParquetFiles, WriteParquet,
};
use crate::plans::ir::plan::{Plan, PlanNode};
use crate::plans::{IoOperation, Operation, PlanExecutor, PlanResult};
use crate::schema::compare::schemas_equal_ignoring_metadata;
use crate::schema::{ArrayType, DataType, SchemaRef, StructType};
use crate::table_properties::ParquetCompressionCodec;
use crate::uri_reference::scheme_len;
use crate::{
    EvaluationHandler as _, FileMeta, FilteredEngineData, KernelError, KernelResult,
    KernelResultIterator, StorageHandler as _,
};

/// A synchronous, test-only [`PlanExecutor`].
///
/// Scans read files through the sync module's Arrow read core, which also backs the
/// [`JsonHandler`] and [`ParquetHandler`] traits. [`IoOperation`]s use the sync storage handler.
/// Multi-file Parquet writes without a row-count target accumulate nonempty input into one file.
///
/// All I/O is performed synchronously via [`futures::executor::block_on`]; cloud-backed stores are
/// not supported (see [`super`] module docs).
///
/// Each new executor has its own store for retained relations. Clones share the store, and
/// dropping its last owner releases the retained relations.
///
/// [`JsonHandler`]: crate::JsonHandler
/// [`ParquetHandler`]: crate::ParquetHandler
#[derive(Clone)]
pub struct SyncPlanExecutor {
    storage: Arc<SyncStorageHandler>,
    relation_store: Arc<Mutex<HashMap<RelationId, RetainedRelation>>>,
}

// Distinct IDs prevent a ref from another executor from resolving to a local relation.
static NEXT_RELATION_ID: AtomicU64 = AtomicU64::new(0);

struct RetainedRelation {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl SyncPlanExecutor {
    /// Create a `SyncPlanExecutor` over `store`, or over a per-URL [`LocalFileSystem`] when `None`.
    ///
    /// [`LocalFileSystem`]: crate::object_store::local::LocalFileSystem
    pub fn new(store: Option<Arc<DynObjectStore>>) -> Self {
        Self {
            storage: Arc::new(SyncStorageHandler::new(store)),
            relation_store: Default::default(),
        }
    }

    /// Retains an Arrow batch and returns a ref readable by this executor and its clones.
    /// `name` is prepended to the relation ID as a debug hint.
    ///
    /// Returns an error if `schema` differs from the batch schema or retention fails.
    pub fn create_ref(
        &self,
        name: &str,
        schema: SchemaRef,
        record_batch: RecordBatch,
    ) -> KernelResult<RelationRef> {
        self.retain_relation(name, schema, vec![record_batch])
    }
}

// Convenience constructor for tests that don't customize the object store.
impl Default for SyncPlanExecutor {
    fn default() -> Self {
        Self::new(None)
    }
}

impl PlanExecutor for SyncPlanExecutor {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        match op {
            Operation::IoOperation(io_op) => self.execute_io(io_op),
            Operation::QueryPlan(query) => self.execute_query(query),
        }
    }

    fn execute_and_retain(&self, name: &str, plan: Plan) -> KernelResult<RelationRef> {
        let schema = Arc::clone(&plan.schema);
        let batches = self.eval_plan(plan)?;
        self.retain_relation(name, schema, batches)
    }
}

impl SyncPlanExecutor {
    fn execute_io(&self, op: IoOperation) -> KernelResult<PlanResult> {
        match op {
            IoOperation::FileListing { url, end } => {
                // `StorageHandler::list_from` returns a non-`Send` iterator, so we collect into
                // a `Vec` first to convert into a `Send` iterator.
                // TODO(#2619): Evaluate whether StorageHandler should just return `Send` iterators
                let metas: Vec<KernelResult<FileMeta>> =
                    self.storage.list_from(&url, end.as_ref())?.collect();
                Ok(PlanResult::FileMeta(Box::new(metas.into_iter())))
            }
            IoOperation::ReadBytes { files } => {
                // `StorageHandler::read_files` returns a non-`Send` iterator, so we collect into
                // a `Vec` first to convert into a `Send` iterator.
                // TODO(#2619): Evaluate whether StorageHandler should just return `Send` iterators
                let bytes: Vec<KernelResult<Bytes>> = self.storage.read_files(files)?.collect();
                Ok(PlanResult::Bytes(Box::new(bytes.into_iter())))
            }
            IoOperation::WriteBytes {
                url,
                data,
                overwrite,
            } => {
                self.storage.put(&url, data, overwrite)?;
                Ok(PlanResult::Unit)
            }
            IoOperation::HeadFile { url } => {
                let meta = self.storage.head(&url)?;
                Ok(PlanResult::FileMeta(Box::new(std::iter::once(Ok(meta)))))
            }
            IoOperation::AtomicCopy {
                source,
                destination,
            } => {
                self.storage.copy_atomic(&source, &destination)?;
                Ok(PlanResult::Unit)
            }
            IoOperation::ParquetFooter { file } => {
                let footer = parquet_footer(self.storage.store(), &file)?;
                Ok(PlanResult::ParquetFooter(footer))
            }
        }
    }

    /// Evaluates `query` by materializing each node's output in slice (topological) order, then
    /// streams the terminal (last) node's batches to the caller.
    fn execute_query(&self, query: Plan) -> KernelResult<PlanResult> {
        let terminal = self.eval_plan(query)?;
        let batches = terminal
            .into_iter()
            .map(|batch| Ok(Box::new(ArrowEngineData::new(batch)) as _));
        Ok(PlanResult::Data(Box::new(batches)))
    }

    fn eval_plan(&self, plan: Plan) -> KernelResult<Vec<RecordBatch>> {
        let mut outputs: Vec<Vec<RecordBatch>> = Vec::with_capacity(plan.nodes.len());
        for node in plan.nodes {
            let output = self.eval_node(node, &outputs)?;
            // Every consumer, including the caller of the final node, sees nested children with
            // their ancestors' null masks applied. Project can introduce new nullable structs.
            outputs.push(
                output
                    .into_iter()
                    .map(fix_record_batch_nested_null_masks)
                    .try_collect()?,
            );
        }
        outputs
            .pop()
            .ok_or_else(|| KernelError::generic("plan has no nodes"))
    }

    /// Evaluates a single plan node. `node.inputs` are indices into `outputs`, the
    /// already-materialized results of every prior node, in the node's declared input order.
    fn eval_node(
        &self,
        node: PlanNode,
        results: &[Vec<RecordBatch>],
    ) -> KernelResult<Vec<RecordBatch>> {
        let PlanNode { op, inputs } = node;
        match op {
            Operator::ScanJson(ScanJson {
                files,
                file_constant_columns,
                schema,
            }) => self.eval_scan(FileType::Json, files, file_constant_columns, schema),
            Operator::ScanParquet(ScanParquet {
                files,
                file_constant_columns,
                schema,
            }) => self.eval_scan(FileType::Parquet, files, file_constant_columns, schema),
            Operator::Values(values) => Ok(vec![values_to_record_batch(values)?]),
            Operator::RelationSource(relation_ref) => self.eval_relation_source(&relation_ref),
            Operator::UnionAll(_) => Ok(Vec::from_iter(
                inputs.iter().flat_map(|&i| results[i].iter().cloned()),
            )),
            Operator::Project(project) => eval_project(project, &results[inputs[0]]),
            Operator::Filter(filter) => eval_filter(filter.predicate, &results[inputs[0]]),
            Operator::DynamicScan(dynamic_scan) => {
                self.eval_dynamic_scan(dynamic_scan, &results[inputs[0]])
            }
            Operator::Aggregate(aggregate) => eval_aggregate(&aggregate, &results[inputs[0]]),
            Operator::PrefixSum(prefix_sum) => eval_prefix_sum(&prefix_sum, &results[inputs[0]]),
            Operator::WriteJson(write) => {
                self.eval_write_json(&write, inputs.iter().flat_map(|&i| results[i].iter()))
            }
            Operator::WriteParquet(write) => {
                self.eval_write_parquet(&write, inputs.iter().flat_map(|&i| results[i].iter()))
            }
            Operator::WriteMultiParquetFiles(write) => self.eval_write_multi_parquet_files(
                &write,
                inputs.iter().flat_map(|&i| results[i].iter()),
            ),
            Operator::SemiJoin(join) => {
                eval_semi_join(join, &results[inputs[0]], &results[inputs[1]])
            }
            Operator::InnerJoin(join) => {
                eval_inner_join(&join, &results[inputs[0]], &results[inputs[1]])
            }
        }
    }

    fn eval_write_json<'a>(
        &self,
        write: &WriteJson,
        input: impl Iterator<Item = &'a RecordBatch> + Clone + Send,
    ) -> KernelResult<Vec<RecordBatch>> {
        let WriteJson {
            schema,
            file_path,
            overwrite,
            // This executor preserves input order even when `ordered` is false.
            ordered: _ordered,
        } = write;
        let arrow_schema: ArrowSchema = schema
            .as_ref()
            .try_into_arrow()
            .map_err(|err| KernelError::schema(format!("Unsupported write schema: {err}")))?;
        let expected_schema = StructType::try_from_arrow(&arrow_schema)?;
        for batch in input.clone() {
            let batch_schema = StructType::try_from_arrow(batch.schema().as_ref())?;
            if !schemas_equal_ignoring_metadata(&batch_schema, &expected_schema) {
                return Err(KernelError::schema(
                    "Write input batch schema does not match the declared schema",
                ));
            }
        }
        if input.clone().all(|batch| batch.num_rows() == 0) {
            return Err(KernelError::generic(
                "Write requires at least one input row",
            ));
        }
        let bytes = to_json_bytes(input.map(|batch| {
            Ok(FilteredEngineData::with_all_rows_selected(Box::new(
                ArrowEngineData::new(batch.clone()),
            )))
        }))?;
        Ok(vec![self.write_file_result(
            file_path,
            bytes.into(),
            *overwrite,
        )?])
    }

    fn eval_write_parquet<'a>(
        &self,
        write: &WriteParquet,
        input: impl Iterator<Item = &'a RecordBatch>,
    ) -> KernelResult<Vec<RecordBatch>> {
        let input = input.cloned().collect::<Vec<_>>();
        if input.iter().all(|batch| batch.num_rows() == 0) {
            return Err(KernelError::generic(
                "Write requires at least one input row",
            ));
        }
        let stats = if write.stats_agg.is_empty() {
            vec![]
        } else {
            eval_aggregate(
                &parquet_stats_aggregate(&write.stats_agg, &write.output_schema)?,
                &input,
            )?
        };
        let output_schema = Arc::new(write.output_schema.as_ref().try_into_arrow()?);
        let (schema, options) = Self::parquet_schema_and_options(
            &write.write_schema,
            write.compression_codec,
            write.data_page_format,
        )?;
        let bytes =
            Self::generate_parquet_bytes(&write.write_schema, schema, options, input.iter())?
                .ok_or_else(|| KernelError::generic("Write requires at least one input row"))?;
        let meta = self.write_file_result(&write.file_path, bytes, write.overwrite)?;
        let columns = meta
            .columns()
            .iter()
            .chain(stats.iter().flat_map(|batch| batch.columns()))
            .cloned()
            .collect_vec();
        Ok(vec![RecordBatch::try_new(output_schema, columns)?])
    }

    /// Applies codec and data-page choices while preserving `FILE` annotations.
    /// Unspecified options and compression levels use parquet-rs defaults.
    fn parquet_schema_and_options(
        write_schema: &StructType,
        compression_codec: Option<ParquetCompressionCodec>,
        data_page_format: Option<ParquetDataPageFormat>,
    ) -> KernelResult<(Arc<ArrowSchema>, ArrowWriterOptions)> {
        let schema = Arc::new(write_schema.try_into_arrow()?);
        let options = data_file_writer_options(&schema, write_schema)?;
        if compression_codec.is_none() && data_page_format.is_none() {
            return Ok((schema, options));
        }
        let mut properties = WriterProperties::builder();
        if let Some(codec) = compression_codec {
            let compression = match codec {
                ParquetCompressionCodec::Uncompressed => Compression::UNCOMPRESSED,
                ParquetCompressionCodec::Snappy => Compression::SNAPPY,
                ParquetCompressionCodec::Gzip => Compression::GZIP(Default::default()),
                ParquetCompressionCodec::Lz4 => Compression::LZ4,
                ParquetCompressionCodec::Lz4Raw => Compression::LZ4_RAW,
                ParquetCompressionCodec::Zstd => Compression::ZSTD(Default::default()),
            };
            properties = properties.set_compression(compression);
        }
        if let Some(format) = data_page_format {
            properties = properties.set_writer_version(match format {
                ParquetDataPageFormat::DataPageV1 => WriterVersion::PARQUET_1_0,
                ParquetDataPageFormat::DataPageV2 => WriterVersion::PARQUET_2_0,
            });
        }
        Ok((schema, options.with_properties(properties.build())))
    }

    fn generate_parquet_bytes<'a>(
        write_schema: &StructType,
        schema: Arc<ArrowSchema>,
        options: ArrowWriterOptions,
        input: impl Iterator<Item = &'a RecordBatch> + Send,
    ) -> KernelResult<Option<Bytes>> {
        let mut has_rows = false;
        // Input order is preserved even when `ordered` is false.
        let batches = input.cloned().map(|batch| {
            validate_file_values_for_write(&batch, write_schema)?;
            has_rows |= batch.num_rows() != 0;
            Ok(batch)
        });
        let bytes = to_parquet_bytes(schema, options, batches)?;
        Ok(has_rows.then_some(bytes.into()))
    }

    fn eval_write_multi_parquet_files<'a>(
        &self,
        write: &WriteMultiParquetFiles,
        input: impl Iterator<Item = &'a RecordBatch>,
    ) -> KernelResult<Vec<RecordBatch>> {
        let (schema, options) = Self::parquet_schema_and_options(
            &write.write_schema,
            write.compression_codec,
            write.data_page_format,
        )?;
        // Serialize every file before publishing any, including validating empty batches.
        let expected_schema = StructType::try_from_arrow(schema.as_ref())?;
        let aggregate = (!write.stats_agg.is_empty())
            .then(|| parquet_stats_aggregate(&write.stats_agg, &write.output_schema))
            .transpose()?;
        let serialize = |batches: &[RecordBatch]| -> KernelResult<_> {
            Self::generate_parquet_bytes(
                &write.write_schema,
                schema.clone(),
                options.clone(),
                batches.iter(),
            )?
            .map(|bytes| {
                let stats = aggregate
                    .as_ref()
                    .map(|aggregate| eval_aggregate(aggregate, batches))
                    .transpose()?
                    .unwrap_or_default();
                Ok((bytes, stats))
            })
            .transpose()
        };
        let mut files = Vec::new();
        let mut batches = Vec::new();
        let mut rows = 0u64;
        for batch in input {
            let batch_schema = StructType::try_from_arrow(batch.schema().as_ref())?;
            if !schemas_equal_ignoring_metadata(&batch_schema, &expected_schema) {
                return Err(KernelError::schema(
                    "WriteMultiParquetFiles input schema does not match",
                ));
            }
            batches.push(batch.clone());
            rows = rows.saturating_add(batch.num_rows() as u64);
            if write
                .target_rows_per_file
                .is_some_and(|target| rows >= target.get())
            {
                files.extend(serialize(&batches)?);
                batches.clear();
                rows = 0;
            }
        }
        if !batches.is_empty() {
            files.extend(serialize(&batches)?);
        }
        let output_schema: Arc<ArrowSchema> =
            Arc::new(write.output_schema.as_ref().try_into_arrow()?);
        let mut output = Vec::new();
        for (bytes, stats) in files {
            let file_name = write.file_namer.next_path()?;
            let invalid_path = || {
                KernelError::generic(
                    "WriteMultiParquetFiles requires a nonempty relative file path beneath its base URL, \
                     without a query or fragment",
                )
            };
            if scheme_len(&file_name).is_some() || file_name.contains(['?', '#']) {
                return Err(invalid_path());
            }
            let path = resolve_file_uri(write.base_url(), &file_name)?;
            let file_name = path
                .as_str()
                .strip_prefix(write.base_url().as_str())
                .ok_or_else(invalid_path)?
                .to_owned();
            let meta = self.write_file_result(&path, bytes, false)?;
            let columns = std::iter::once(Arc::new(StringArray::from(vec![file_name])) as ArrayRef)
                .chain(meta.columns().iter().cloned())
                .chain(stats.iter().flat_map(|batch| batch.columns()).cloned())
                .collect();
            output.push(RecordBatch::try_new(output_schema.clone(), columns)?);
        }
        Ok(output)
    }

    fn write_file_result(
        &self,
        file_path: &url::Url,
        bytes: Bytes,
        overwrite: bool,
    ) -> KernelResult<RecordBatch> {
        put_bytes(self.storage.store(), file_path, bytes, overwrite)?;
        // TODO(#3070): Preserve write success when the following HEAD fails.
        let meta = self.storage.head(file_path)?;
        let size = i64::try_from(meta.size)
            .map_err(|_| KernelError::generic("Written file size exceeds LONG range"))?;
        values_to_record_batch(Values::new(
            FILE_META_SCHEMA.clone(),
            vec![vec![
                meta.location.to_string().into(),
                size.into(),
                meta.last_modified.into(),
            ]],
        ))
    }

    /// Reads `files` as `file_type`, broadcasting each file's [`ScanFile::file_constants`] into the
    /// output columns named by `file_constant_columns` (see [`ScanParquet`]). Columns not sourced
    /// from a file constant are read from the file itself.
    ///
    /// Files are read one at a time so each batch stays associated with the file whose constants
    /// must be broadcast onto it.
    fn eval_scan(
        &self,
        file_type: FileType,
        files: Vec<ScanFile>,
        file_constant_columns: Vec<String>,
        schema: SchemaRef,
    ) -> KernelResult<Vec<RecordBatch>> {
        // The engine reads only the non-constant columns; constants are spliced in afterwards.
        let read_fields = schema
            .fields()
            .filter(|f| !file_constant_columns.contains(f.name()))
            .cloned();
        let read_schema = Arc::new(StructType::try_new(read_fields)?);
        let output_schema: Arc<ArrowSchema> = Arc::new(schema.as_ref().try_into_arrow()?);

        let store = self.storage.store();
        let mut batches = Vec::new();
        for file in files {
            let metas = [file.meta.clone()];
            let read_schema = read_schema.clone();
            // The two constructors have distinct `impl Iterator` types, so box to unify the arms.
            let data: Box<dyn KernelResultIterator<ArrowEngineData>> = match file_type {
                FileType::Json => Box::new(read_files_arrow(
                    store,
                    &metas,
                    read_schema,
                    None,
                    try_create_from_json,
                )),
                FileType::Parquet => Box::new(read_files_arrow(
                    store,
                    &metas,
                    read_schema,
                    None,
                    try_create_from_parquet,
                )),
            };
            for batch in data {
                let batch: RecordBatch = batch?.into();
                let columns = splice_file_constants(
                    batch,
                    &schema,
                    &file_constant_columns,
                    &file.file_constants,
                )?;
                // Reconcile writer-chosen map/list field names to `output_schema`'s before
                // `try_new` asserts the schema. See `coerce_columns_to_schema`.
                let columns = coerce_columns_to_schema(columns, &output_schema)?;
                batches.push(RecordBatch::try_new(output_schema.clone(), columns)?);
            }
        }
        Ok(batches)
    }

    /// Reads files named by `input` rows.
    fn eval_dynamic_scan(
        &self,
        dynamic_scan: DynamicScan,
        input: &[RecordBatch],
    ) -> KernelResult<Vec<RecordBatch>> {
        let files = dynamic_scan_files(&dynamic_scan, input)?;
        self.eval_scan(
            dynamic_scan.file_type,
            files,
            dynamic_scan.file_constant_columns,
            dynamic_scan.schema,
        )
    }

    fn eval_relation_source(&self, relation_ref: &RelationRef) -> KernelResult<Vec<RecordBatch>> {
        let retained_relations = self
            .relation_store
            .lock()
            .map_err(|_| KernelError::internal_error("retained relations mutex poisoned"))?;
        let retained = retained_relations.get(relation_ref.id()).ok_or_else(|| {
            KernelError::generic(format!(
                "RelationSource references unknown relation id {}",
                relation_ref.id()
            ))
        })?;
        // TODO(#3485): schema equality currently does not consider field order.
        if &retained.schema != relation_ref.schema() {
            return Err(KernelError::generic(format!(
                "RelationSource schema does not match retained relation id {}",
                relation_ref.id()
            )));
        }
        // RecordBatch clones share their Arrow arrays and is relatively cheap.
        Ok(retained.batches.clone())
    }

    fn retain_relation(
        &self,
        name: &str,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> KernelResult<RelationRef> {
        validate_relation_batches(&schema, &batches)?;
        let counter = NEXT_RELATION_ID
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| KernelError::internal_error("relation id space exhausted"))?;
        let id = format!("{name}-{counter}");
        self.relation_store
            .lock()
            .map_err(|_| KernelError::internal_error("retained relations mutex poisoned"))?
            .insert(
                id.clone(),
                RetainedRelation {
                    schema: schema.clone(),
                    batches,
                },
            );
        Ok(RelationRef::new(id, schema))
    }
}

fn validate_relation_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> KernelResult<()> {
    let arrow_schema: ArrowSchema = schema.as_ref().try_into_arrow()?;
    for batch in batches {
        if batch.schema().as_ref() != &arrow_schema {
            return Err(KernelError::generic(
                "record batch schema does not match relation schema",
            ));
        }
    }
    Ok(())
}

fn dynamic_scan_files(
    dynamic_scan: &DynamicScan,
    input: &[RecordBatch],
) -> KernelResult<Vec<ScanFile>> {
    let mut files = Vec::new();
    for batch in input {
        let path = extract_column(batch, dynamic_scan.path_column.path())?;
        let path = path.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            KernelError::generic(format!(
                "Expected STRING Load path, got {:?}",
                path.data_type()
            ))
        })?;
        let size = extract_column(batch, dynamic_scan.file_size_column.path())?;
        let size = size.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
            KernelError::generic(format!(
                "Expected LONG Load file size, got {:?}",
                size.data_type()
            ))
        })?;
        let last_modified = extract_column_ref(batch, dynamic_scan.last_modified_column.path())?;
        let last_modified = last_modified
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                KernelError::generic(format!(
                    "Expected LONG Load last modified, got {:?}",
                    last_modified.data_type()
                ))
            })?;
        let dv = match &dynamic_scan.dv_column {
            Some(dv_column) => {
                let dv_path = dv_column.path();
                let dv = extract_column(batch, dv_path)?;
                let dv_ancestors: Vec<_> = (1..dv_path.len())
                    .map(|len| extract_column(batch, &dv_path[..len]))
                    .try_collect()?;
                Some((dv, dv_ancestors))
            }
            None => None,
        };

        for row in 0..batch.num_rows() {
            if path.is_null(row) {
                return Err(KernelError::generic("DynamicScan path must not be null"));
            }
            if let Some((dv, dv_ancestors)) = &dv
                && dv.is_valid(row)
                && dv_ancestors.iter().all(|ancestor| ancestor.is_valid(row))
            {
                return Err(KernelError::unsupported(
                    "SyncPlanExecutor DynamicScan with deletion vectors",
                ));
            }
            let path = path.value(row);
            let location = dynamic_scan.base_url.join(path)?;
            if size.is_null(row) {
                return Err(KernelError::generic(
                    "DynamicScan file size must not be null",
                ));
            }
            let size = size.value(row);
            if size <= 0 {
                return Err(KernelError::generic(
                    "DynamicScan file size must be positive",
                ));
            }
            let size = u64::try_from(size)
                .map_err(|_| KernelError::generic("DynamicScan file size must fit in a u64"))?;
            if last_modified.is_null(row) {
                return Err(KernelError::generic(
                    "DynamicScan last-modified time must not be null",
                ));
            }
            let last_modified = last_modified.value(row);
            let file_constants = dynamic_scan
                .file_constant_columns
                .iter()
                .map(|name| scalar_value(extract_column(batch, &[name])?.as_ref(), row))
                .try_collect()?;
            files.push(ScanFile {
                meta: FileMeta {
                    location,
                    last_modified,
                    size,
                },
                file_constants,
            });
        }
    }
    Ok(files)
}

fn parquet_stats_aggregate(
    stats_agg: &[StatsAgg],
    output_schema: &SchemaRef,
) -> KernelResult<Aggregate> {
    let (names, aggs): (Vec<_>, Vec<_>) = stats_agg
        .iter()
        .map(|stats| (stats.name.as_str(), stats.agg.clone()))
        .unzip();
    Ok(Aggregate {
        group_by: vec![],
        aggs,
        schema: output_schema.project(&names)?,
    })
}

fn eval_project(project: Project, input: &[RecordBatch]) -> KernelResult<Vec<RecordBatch>> {
    let Some(first_batch) = input.first() else {
        return Ok(vec![]);
    };
    let input_schema = Arc::new(StructType::try_from_arrow(first_batch.schema().as_ref())?);
    let evaluator = ArrowEvaluationHandler.new_expression_evaluator(
        input_schema,
        project.expr,
        project.schema.as_ref().clone().into(),
    )?;
    input
        .iter()
        .map(|batch| {
            evaluator
                .evaluate(&ArrowEngineData::new(batch.clone()))?
                .try_into_record_batch()
        })
        .collect()
}

fn eval_filter(predicate: PredicateRef, input: &[RecordBatch]) -> KernelResult<Vec<RecordBatch>> {
    let Some(first_batch) = input.first() else {
        return Ok(vec![]);
    };
    let input_schema = Arc::new(StructType::try_from_arrow(first_batch.schema().as_ref())?);
    let evaluator = ArrowEvaluationHandler.new_predicate_evaluator(input_schema, predicate)?;
    input
        .iter()
        .map(|batch| {
            let mask = evaluator
                .evaluate(&ArrowEngineData::new(batch.clone()))?
                .try_into_record_batch()?;
            let mask = mask
                .column(0)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    KernelError::generic("Filter predicate did not produce a boolean array")
                })?;
            Ok(filter_record_batch(batch, mask)?)
        })
        .collect()
}

fn eval_semi_join(
    join: SemiJoin,
    probe: &[RecordBatch],
    build: &[RecordBatch],
) -> KernelResult<Vec<RecordBatch>> {
    let probe_columns = Vec::from_iter(join.keys.iter().map(|key| key.probe().clone()));
    let build_columns = Vec::from_iter(join.keys.iter().map(|key| key.build().clone()));
    let mut build_keys = HashSet::new();
    for batch in build {
        build_keys.extend(encode_keys_as_rows(batch, &build_columns)?);
    }

    probe
        .iter()
        .map(|batch| {
            let keep = encode_keys_as_rows(batch, &probe_columns)?
                .into_iter()
                .map(|key| join.inverted != build_keys.contains(&key));
            Ok(filter_record_batch(batch, &BooleanArray::from_iter(keep))?)
        })
        .collect()
}

/// Builds output columns in `schema` order: each column named in `file_constant_columns` is
/// broadcast from `constants` (at the matching slot), and every other column is drained in turn
/// from `batch`, which holds exactly the non-constant columns in schema order.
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
                Some(slot) => constants[slot].to_array(rows),
                None => read_columns.next().ok_or_else(|| {
                    KernelError::generic("scan output has fewer columns than schema")
                }),
            },
        )
        .collect()
}

/// Encodes `columns` of `batch` as one comparable/hashable [`OwnedRow`] key per input row.
///
/// Empty `columns` (e.g. ungrouped aggregation) yields a vec of empty keys that self-compare equal
pub(super) fn encode_keys_as_rows(
    batch: &RecordBatch,
    columns: &[ColumnName],
) -> KernelResult<Vec<OwnedRow>> {
    if columns.is_empty() {
        let key = RowConverter::new(vec![])?.parser().parse(&[]).owned();
        return Ok(vec![key; batch.num_rows()]);
    }
    let arrays: Vec<_> = columns
        .iter()
        .map(|name| extract_column(batch, name))
        .try_collect()?;
    encode_arrays_as_rows(&arrays)
}

/// Encodes the rows of non-empty, equal-length `arrays` as one [`OwnedRow`] key per row.
pub(super) fn encode_arrays_as_rows(arrays: &[ArrayRef]) -> KernelResult<Vec<OwnedRow>> {
    // Constructing RowConverter requires a `SortField`. We initialize default, unsorted field for
    // each column.
    let sort_fields = arrays
        .iter()
        .map(|array| SortField::new(array.data_type().clone()))
        .collect();
    let converter = RowConverter::new(sort_fields)?;
    let rows = converter.convert_columns(arrays)?;
    Ok(rows.iter().map(|row| row.owned()).collect())
}

fn scalar_value(array: &dyn Array, row: usize) -> KernelResult<Scalar> {
    if array.is_null(row) {
        return Ok(Scalar::Null(DataType::try_from_arrow(array.data_type())?));
    }
    if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(Scalar::String(strings.value(row).to_string()));
    }
    if let Some(longs) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(Scalar::Long(longs.value(row)));
    }
    Err(KernelError::unsupported(format!(
        "Scalar conversion from array type {:?}",
        array.data_type()
    )))
}

/// Materialize a [`Values`] node's literal rows into a [`RecordBatch`]. An empty relation (the
/// [`PlanBuilder::build`] output for an absent input) yields zero-row data.
///
/// [`PlanBuilder::build`]: crate::plans::PlanBuilder::build
fn values_to_record_batch(values: Values) -> KernelResult<RecordBatch> {
    let Values { schema, rows } = values;
    let columns: Vec<ArrayRef> = schema
        .fields()
        .enumerate()
        .map(|(col, field)| -> KernelResult<ArrayRef> {
            let element_type = ArrayType::new(field.data_type().clone(), true);
            let column = ArrayData::try_new(element_type, rows.iter().map(|row| row[col].clone()))?;
            // This produces a single array row. The array contains n elements, one for each
            // attribute of the column.
            let list = Scalar::Array(column).to_array(1)?;
            let list = list.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                KernelError::generic("Values: Scalar::Array did not lower to a ListArray")
            })?;
            let (_field, _offsets, values, _nulls) = list.clone().into_parts();
            Ok(values)
        })
        .try_collect()?;
    let schema = Arc::new(schema.as_ref().try_into_arrow()?);
    Ok(RecordBatch::try_new(schema, columns)?)
}

#[cfg(test)]
mod tests {
    use std::num::NonZero;

    use prost::Message as _;
    use rstest::rstest;
    use test_utils::{assert_batches_sorted_eq, sort_lines};
    use url::Url;
    use uuid::Uuid;

    use super::*;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::arrow::array::{AsArray, StructArray};
    use crate::arrow::buffer::{BooleanBuffer, NullBuffer};
    #[cfg(feature = "arrow-60")]
    use crate::arrow::compute::concat_batches;
    use crate::arrow::datatypes::{DataType as ArrowDataType, Field, Int64Type};
    use crate::arrow::util::pretty::pretty_format_batches;
    use crate::engine::arrow_utils::parse_json_impl;
    #[cfg(feature = "arrow-60")]
    use crate::engine::file_groups;
    use crate::engine::sync::get_bytes;
    use crate::expressions::{
        Expression, Predicate, StructData, TryFromStructRows, col, column_name, expr, lit, null_lit,
    };
    use crate::object_store::memory::InMemory;
    use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use crate::parquet::basic::{Compression, LogicalType, PageType};
    use crate::parquet::file::reader::FileReader;
    use crate::parquet::file::serialized_reader::SerializedFileReader;
    use crate::plans::ir::nodes::{Agg, FILES_META_SCHEMA, ParquetDataPageFormat, StatsAgg};
    use crate::plans::proto::plan as proto_plan;
    use crate::plans::{FileNamer, PlanBuilder, PlanExecutorExt};
    use crate::schema::{MapType, MetadataValue, StructField, ToSchema as _, schema, schema_ref};
    use crate::table_properties::ParquetCompressionCodec;
    use crate::unit_test_utils::assert_result_error_with_message;

    fn write_plan(
        inputs: impl IntoIterator<Item = PlanBuilder>,
        path: &Url,
        overwrite: bool,
        ordered: bool,
        file_type: FileType,
    ) -> KernelResult<Plan> {
        let inputs = Vec::from_iter(inputs);
        match file_type {
            FileType::Json => PlanBuilder::write_json(inputs, path.clone(), overwrite, ordered),
            FileType::Parquet => {
                let schema = inputs[0].schema().clone();
                PlanBuilder::write_parquet(
                    inputs,
                    WriteParquet::new(schema, path.clone())
                        .with_overwrite(overwrite)
                        .with_ordered(ordered),
                )
            }
        }?
        .build()
    }

    fn write_and_check_output(
        executor: &SyncPlanExecutor,
        plan: Plan,
        expected_rows: &[&str],
        expected_stats: &[&str],
    ) -> KernelResult<Vec<RecordBatch>> {
        assert!(
            FILE_META_SCHEMA
                .fields()
                .eq(plan.schema.fields().take(FILE_META_SCHEMA.num_fields()))
        );
        let output_schema: ArrowSchema = plan.schema.as_ref().try_into_arrow()?;
        let (file_type, path, schema) = plan
            .nodes
            .iter()
            .rev()
            .find_map(|node| match &node.op {
                Operator::WriteJson(write) => {
                    Some((FileType::Json, Some(&write.file_path), &write.schema))
                }
                Operator::WriteParquet(write) => Some((
                    FileType::Parquet,
                    Some(&write.file_path),
                    &write.write_schema,
                )),
                Operator::WriteMultiParquetFiles(write) => {
                    Some((FileType::Parquet, None, &write.write_schema))
                }
                _ => None,
            })
            .expect("expected a write");
        let (path, schema) = (path.cloned(), schema.clone());
        let read_schema: ArrowSchema = schema.as_ref().try_into_arrow()?;
        let meta_schema: Arc<ArrowSchema> =
            Arc::new(FileMeta::schema_ref().as_ref().try_into_arrow()?);
        let result = executor.execute_op(Operation::QueryPlan(plan))?;
        let data = result.into_data()?.map(|data| {
            let batch = data?.try_into_record_batch()?;
            assert_eq!(batch.schema().as_ref(), &output_schema);
            let columns = (FILE_META_SCHEMA.num_fields()..batch.num_columns()).collect_vec();
            if columns.is_empty() {
                assert!(expected_stats.is_empty());
            } else {
                assert_batches_sorted_eq!(expected_stats, &[batch.project(&columns)?]);
            }
            let metadata = RecordBatch::try_new(
                meta_schema.clone(),
                batch.columns()[..FILE_META_SCHEMA.num_fields()].to_vec(),
            )?;
            Ok(Box::new(ArrowEngineData::new(metadata)) as Box<dyn crate::EngineData>)
        });
        let meta = FileMeta::collect_batches(data)?;
        let path = path.unwrap_or_else(|| meta.location.clone());
        assert_eq!(meta, executor.storage.head(&path)?);
        assert_eq!(
            meta.size,
            get_bytes(executor.storage.store(), &path)?.len() as u64
        );
        let scan = match file_type {
            FileType::Json => PlanBuilder::scan_json([meta], &[], schema),
            FileType::Parquet => PlanBuilder::scan_parquet([meta], &[], schema),
        }?
        .build()?;
        let batches = executor.eval_plan(scan)?;
        for batch in &batches {
            assert_eq!(batch.schema().as_ref(), &read_schema);
        }
        assert_batches_sorted_eq!(expected_rows, &batches);
        Ok(batches)
    }

    #[rstest]
    fn write_writes_all_inputs_and_honors_options(
        #[values(FileType::Json, FileType::Parquet)] file_type: FileType,
        #[values(false, true)] ordered: bool,
        #[values(false, true)] in_memory: bool,
        #[values(false, true)] overwrite: bool,
    ) -> KernelResult<()> {
        let dir = tempfile::tempdir()?;
        let path = if in_memory {
            Url::parse("memory:///nested/output")?
        } else {
            Url::from_file_path(dir.path().join("nested/output")).unwrap()
        };
        let store = in_memory.then(|| Arc::new(InMemory::new()) as Arc<DynObjectStore>);
        let executor = SyncPlanExecutor::new(store.clone());
        let schema = schema_ref! { not_null "id": LONG };
        let first = PlanBuilder::union_all([
            PlanBuilder::values(schema.clone(), vec![vec![0i64.into()]])?,
            PlanBuilder::values(schema.clone(), vec![vec![7i64.into()], vec![6i64.into()]])?,
        ])?
        .filter(Predicate::from_expr(expr!(col("id") > 1i64)))?;
        let second = PlanBuilder::union_all([
            PlanBuilder::values(schema.clone(), vec![vec![3i64.into()], vec![4i64.into()]])?,
            PlanBuilder::values(schema.clone(), vec![vec![2i64.into()]])?,
        ])?;
        let empty = PlanBuilder::values(schema.clone(), vec![vec![0i64.into()]])?
            .filter(Predicate::FALSE)?;
        #[rustfmt::skip]
        let expected_rows = &[
            "+----+",
            "| id |",
            "+----+",
            "| 2  |",
            "| 3  |",
            "| 4  |",
            "| 6  |",
            "| 6  |",
            "| 7  |",
            "| 7  |",
            "+----+",
        ];
        let batches = write_and_check_output(
            &executor,
            write_plan(
                [
                    empty.clone(),
                    first.clone(),
                    empty.clone(),
                    second,
                    first,
                    empty,
                ],
                &path,
                overwrite,
                ordered,
                file_type,
            )?,
            expected_rows,
            &[],
        )?;

        let original_bytes = get_bytes(executor.storage.store(), &path)?;
        if ordered {
            let mut ids = batches
                .iter()
                .flat_map(|batch| {
                    batch["id"]
                        .as_primitive::<Int64Type>()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            // Each input's rows must stay together; their order within the group is unrestricted.
            assert_eq!(ids.len(), 7);
            ids[..2].sort_unstable();
            ids[2..5].sort_unstable();
            ids[5..].sort_unstable();
            assert_eq!(ids, [6, 7, 2, 3, 4, 6, 7]);
        }
        let executor = SyncPlanExecutor::new(store);
        let replacement = PlanBuilder::values(schema.clone(), vec![vec![9i64.into()]])?;
        let replacement = write_plan([replacement], &path, overwrite, ordered, file_type)?;
        if overwrite {
            #[rustfmt::skip]
            let expected_rows = &[
                "+----+",
                "| id |",
                "+----+",
                "| 9  |",
                "+----+",
            ];
            write_and_check_output(&executor, replacement, expected_rows, &[])?;
        } else {
            let result = executor.execute_op(Operation::QueryPlan(replacement));
            assert!(matches!(result, Err(KernelError::FileAlreadyExists(_))));
            assert_eq!(get_bytes(executor.storage.store(), &path)?, original_bytes);
        }

        Ok(())
    }

    #[rstest]
    fn write_rejects_empty_input(
        #[values(FileType::Json, FileType::Parquet)] file_type: FileType,
    ) -> KernelResult<()> {
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let input =
            PlanBuilder::values(schema_ref! { not_null "id": LONG }, vec![vec![1i64.into()]])?
                .filter(Predicate::FALSE)?;
        let path = Url::parse("memory:///output")?;
        let original = Bytes::from_static(b"original contents");
        executor.storage.put(&path, original.clone(), false)?;
        let plan = write_plan([input], &path, true, false, file_type)?;
        assert!(matches!(
            executor.execute_op(Operation::QueryPlan(plan)),
            Err(KernelError::Generic(message)) if message.contains("at least one input row")
        ));
        assert_eq!(get_bytes(executor.storage.store(), &path)?, original);
        Ok(())
    }

    #[rstest]
    #[case::wrong_type(schema_ref! { not_null "id": STRING }, "bad".into(), false)]
    #[case::missing_field(schema_ref! { not_null "other": LONG }, 1i64.into(), false)]
    #[case::wrong_nullability(schema_ref! { nullable "id": LONG }, 1i64.into(), false)]
    #[case::metadata_only(
        schema_ref! { (StructField::not_null("id", DataType::LONG).with_metadata([("tag", "other")])) },
        1i64.into(), true
    )]
    fn write_json_checks_batch_schema_before_writing(
        #[case] schema: SchemaRef,
        #[case] value: Scalar,
        #[case] accepted: bool,
        #[values(false, true)] valid_prefix: bool,
    ) -> KernelResult<()> {
        // GIVEN: an existing destination and batches declared with a matching schema.
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let path = Url::parse("memory:///output")?;
        let original = Bytes::from_static(b"original contents");
        executor.storage.put(&path, original.clone(), false)?;
        let inputs = (0..=usize::from(valid_prefix))
            .map(|_| {
                PlanBuilder::values(schema_ref! { not_null "id": LONG }, vec![vec![1i64.into()]])
            })
            .collect::<KernelResult<Vec<_>>>()?;
        let mut plan = write_plan(inputs, &path, true, false, FileType::Json)?;
        let last_input = *plan.nodes.last().unwrap().inputs.last().unwrap();
        let Operator::Values(values) = &mut plan.nodes[last_input].op else {
            panic!("expected Values");
        };
        // WHEN: the executor receives the case's schema for the last input batch.
        values.schema = schema;
        values.rows = vec![vec![value]];
        let result = executor.execute_op(Operation::QueryPlan(plan));

        // THEN: metadata differences are accepted; structural mismatches preserve the destination.
        if accepted {
            result?;
            let expected = "{\"id\":1}\n".repeat(1 + usize::from(valid_prefix));
            assert_eq!(
                get_bytes(executor.storage.store(), &path)?,
                Bytes::from(expected)
            );
        } else {
            assert!(matches!(result, Err(KernelError::Schema(_))));
            assert_eq!(get_bytes(executor.storage.store(), &path)?, original);
        }
        Ok(())
    }

    #[rstest]
    #[case::no_inputs(&[], "batches")]
    #[case::absent_relations(&[None, None], "absent")]
    #[case::empty_batches(&[None, None], "batches")]
    #[case::retained_empty_batches(&[None, None], "retained")]
    #[case::retained_empty_stream(&[], "empty_stream")]
    #[case::populated(&[Some(1), Some(2)], "batches")]
    #[case::mixed(&[None, Some(1), None, Some(2), None], "batches")]
    #[case::retained_mixed(&[None, Some(1), None, Some(2), None], "retained")]
    fn write_multi_parquet_files_returns_stored_files_once_for_shared_consumers(
        #[case] ids: &[Option<i64>],
        #[case] input_kind: &str,
        #[values(false, true)] in_memory: bool,
    ) -> KernelResult<()> {
        // GIVEN: empty or populated inputs and a schema carrying physical field metadata.
        let dir = tempfile::tempdir()?;
        let base = if in_memory {
            Url::parse("memory:///files/")?
        } else {
            Url::from_directory_path(dir.path()).unwrap()
        };
        let executor = SyncPlanExecutor::new(in_memory.then(|| Arc::new(InMemory::new()) as _));
        let schema = schema_ref! {
            (StructField::not_null("id", DataType::LONG)
                .with_metadata([("parquet.field.id", 42i64)])),
        };
        let mut inputs = ids
            .iter()
            .map(|id| {
                if input_kind == "absent" {
                    return PlanBuilder::values(schema.clone(), vec![]);
                }
                PlanBuilder::values(schema.clone(), vec![vec![id.unwrap_or_default().into()]])?
                    .filter(Predicate::literal(id.is_some()))
            })
            .collect::<KernelResult<Vec<_>>>()?;
        if input_kind == "retained" {
            let batches = PlanBuilder::union_all(inputs)?.build()?;
            inputs = vec![PlanBuilder::relation_source(
                executor.execute_and_retain("inputs", batches)?,
            )];
        } else if input_kind == "empty_stream" {
            inputs = vec![PlanBuilder::relation_source(executor.retain_relation(
                "inputs",
                schema.clone(),
                vec![],
            )?)];
        }
        let file_namer = FileNamer::UuidParquet { prefix: None };
        let write = WriteMultiParquetFiles::try_new(schema.clone(), base.clone(), file_namer, [])?;
        let no_present_inputs = inputs.is_empty() || input_kind == "absent";
        let files = PlanBuilder::write_multi_parquet_files(inputs, write);
        if no_present_inputs {
            assert_result_error_with_message(files, "at least one present input");
            assert_eq!(executor.storage.list_from(&base, None)?.count(), 0);
            return Ok(());
        }
        let files = files?;
        assert_eq!(files.schema(), &*FILES_META_SCHEMA);
        // WHEN: two consumers execute the same configured write in one plan.
        let plan = PlanBuilder::union_all([files.clone(), files])?.build()?;
        let actual = executor
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        // THEN: both consumers share completed files; empty input yields no files or descriptors.
        let input_rows = ids.iter().flatten().count();
        let stored = executor
            .storage
            .list_from(&base, None)?
            .collect::<KernelResult<Vec<_>>>()?;
        assert_eq!(stored.is_empty(), input_rows == 0);
        assert_eq!(
            actual.iter().map(RecordBatch::num_rows).sum::<usize>(),
            stored.len() * 2
        );
        let mut rows = Vec::new();
        for meta in &stored {
            let bytes = get_bytes(executor.storage.store(), &meta.location)?;
            assert_eq!(meta.size, bytes.len() as u64);
            assert!(meta.size > 0);
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
            assert_eq!(reader.schema().as_ref(), &schema.as_ref().try_into_arrow()?);
            assert_eq!(
                reader
                    .parquet_schema()
                    .column(0)
                    .self_type()
                    .get_basic_info()
                    .id(),
                42
            );
            let read_rows = reader
                .build()?
                .collect::<std::result::Result<Vec<_>, _>>()?
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>();
            assert!(read_rows > 0);
            let name = meta.location.path_segments().unwrap().next_back().unwrap();
            Uuid::parse_str(name.strip_suffix(".parquet").unwrap()).unwrap();
            let row = vec![
                name.into(),
                meta.location.to_string().into(),
                (meta.size as i64).into(),
                meta.last_modified.into(),
            ];
            rows.extend([row.clone(), row]);
        }
        if !stored.is_empty() {
            let expected = values_to_record_batch(Values::new(FILES_META_SCHEMA.clone(), rows))?;
            let formatted = pretty_format_batches(&[expected])?.to_string();
            let mut expected: Vec<_> = formatted.trim().lines().collect();
            sort_lines!(expected);
            assert_batches_sorted_eq!(expected, &actual);
        }
        if input_rows != 0 {
            let read = PlanBuilder::scan_parquet(stored, &[], schema)?.build()?;
            assert_batches_sorted_eq!(
                ["+----+", "| id |", "+----+", "| 1  |", "| 2  |", "+----+"].as_slice(),
                &executor.eval_plan(read)?
            );
        }
        Ok(())
    }

    #[rstest]
    #[case::no_target(None, &[2, 3, 0, 1], &[6])]
    #[case::combine(Some(10), &[3, 4, 3], &[10])]
    #[case::overshoot(Some(10), &[6, 0, 6], &[12])]
    #[case::remainder(Some(10), &[6, 6, 2], &[2, 12])]
    #[case::undershoot(Some(10), &[3, 4], &[7])]
    #[case::oversized_batch(Some(10), &[25], &[25])]
    #[case::small_target(Some(1), &[2, 3], &[2, 3])]
    #[case::largest_target(Some(u64::MAX), &[2, 3], &[5])]
    #[case::empty_batches(Some(10), &[0, 0], &[])]
    #[case::empty_batches_without_target(None, &[0, 0], &[])]
    fn write_multi_parquet_files_groups_whole_batches_toward_row_target(
        #[case] target_rows: Option<u64>,
        #[case] batch_sizes: &[usize],
        #[case] expected_sizes: &[i64],
    ) -> KernelResult<()> {
        // GIVEN: batches with distinct rows and an optional row-count target.
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let base = Url::parse("memory:///files/")?;
        let schema = schema_ref! { not_null "id": LONG };
        let mut next_id = 0i64;
        let inputs = batch_sizes
            .iter()
            .map(|&size| {
                let rows = (0..size.max(1))
                    .map(|_| {
                        let id = next_id;
                        next_id += i64::from(size != 0);
                        vec![id.into()]
                    })
                    .collect();
                PlanBuilder::values(schema.clone(), rows)?.filter(Predicate::literal(size != 0))
            })
            .collect::<KernelResult<Vec<_>>>()?;
        let mut write = WriteMultiParquetFiles::try_new(
            schema.clone(),
            base.clone(),
            FileNamer::UuidParquet { prefix: None },
            [
                StatsAgg::new("count", Agg::CountStar),
                StatsAgg::new("minimum", Agg::min(column_name!("id"))),
                StatsAgg::new("maximum", Agg::max(column_name!("id"))),
            ],
        )?;
        if let Some(target_rows) = target_rows {
            write = write.with_target_rows_per_file(NonZero::new(target_rows).unwrap());
        }
        let files = PlanBuilder::write_multi_parquet_files(inputs, write)?;

        // WHEN: two consumers share the write.
        let plan = PlanBuilder::union_all([files.clone(), files])?.build()?;
        for name in ["count", "minimum", "maximum"] {
            assert!(plan.schema.field(name).is_some());
        }
        let mut descriptors = Vec::new();
        for batch in executor.eval_plan(plan)? {
            for row in 0..batch.num_rows() {
                let minimum = batch["minimum"].as_primitive::<Int64Type>();
                let maximum = batch["maximum"].as_primitive::<Int64Type>();
                descriptors.push((
                    batch["location"].as_string::<i32>().value(row).to_owned(),
                    batch["count"].as_primitive::<Int64Type>().value(row),
                    (!minimum.is_null(row)).then(|| minimum.value(row)),
                    (!maximum.is_null(row)).then(|| maximum.value(row)),
                ));
            }
        }

        // THEN: whole-batch file sizes meet the soft target and both consumers see the same files.
        let file_count = expected_sizes.len();
        assert_eq!(descriptors.len(), file_count * 2);
        let first = &descriptors[..file_count];
        assert_eq!(first, &descriptors[file_count..]);
        assert_eq!(
            first.iter().map(|(location, ..)| location).unique().count(),
            file_count
        );
        let stored = executor
            .storage
            .list_from(&base, None)?
            .collect::<KernelResult<Vec<_>>>()?;
        assert_eq!(stored.len(), file_count);
        let mut actual_sizes = Vec::new();
        let mut actual_ids = Vec::new();
        for (location, count, minimum, maximum) in first {
            let bytes = get_bytes(executor.storage.store(), &Url::parse(location)?)?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
            actual_sizes.push(reader.metadata().file_metadata().num_rows());
            let mut file_ids = Vec::new();
            for batch in reader.build()? {
                file_ids.extend(
                    batch?["id"]
                        .as_primitive::<Int64Type>()
                        .values()
                        .iter()
                        .copied(),
                );
            }
            assert_eq!(*count, file_ids.len() as i64);
            assert_eq!(*minimum, file_ids.iter().min().copied());
            assert_eq!(*maximum, file_ids.iter().max().copied());
            actual_ids.extend(file_ids);
        }
        actual_sizes.sort_unstable();
        assert_eq!(actual_sizes, expected_sizes);
        actual_ids.sort_unstable();
        assert_eq!(actual_ids, (0..next_id).collect::<Vec<_>>());
        Ok(())
    }

    #[rstest]
    fn write_multi_parquet_files_rejects_late_mismatched_batch_before_publishing(
        #[values(false, true)] empty: bool,
    ) -> KernelResult<()> {
        // GIVEN: a full target-sized batch followed by an invalid, possibly empty batch.
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let base = Url::parse("memory:///files/")?;
        let schema = schema_ref! { not_null "id": LONG };
        let valid = values_to_record_batch(Values::new(schema.clone(), vec![vec![1i64.into()]]))?;
        let invalid = values_to_record_batch(Values::new(
            schema_ref! { not_null "id": STRING },
            if empty {
                vec![]
            } else {
                vec![vec!["bad".into()]]
            },
        ))?;
        let write = WriteMultiParquetFiles::try_new(
            schema,
            base.clone(),
            FileNamer::UuidParquet { prefix: None },
            [],
        )?
        .with_target_rows_per_file(NonZero::new(1).unwrap());

        // WHEN: execution reaches the invalid batch after completing the first file in memory.
        let error = executor
            .eval_write_multi_parquet_files(&write, [&valid, &invalid].into_iter())
            .expect_err("mismatched input must fail");

        // THEN: validation fails before any file is published.
        assert!(matches!(error.without_backtrace(), KernelError::Schema(_)));
        assert_eq!(executor.storage.list_from(&base, None)?.count(), 0);
        Ok(())
    }

    #[test]
    fn write_multi_parquet_files_rejects_late_statistic_error_before_publishing() -> KernelResult<()>
    {
        // GIVEN: a valid file group followed by a group whose SUM overflows.
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let base = Url::parse("memory:///files/")?;
        let schema = schema_ref! { not_null "id": LONG };
        let inputs = [vec![0i64, 1], vec![i64::MAX, 1]]
            .into_iter()
            .map(|ids| {
                PlanBuilder::values(
                    schema.clone(),
                    ids.into_iter().map(|id| vec![id.into()]).collect(),
                )
            })
            .collect::<KernelResult<Vec<_>>>()?;
        let write = WriteMultiParquetFiles::try_new(
            schema,
            base.clone(),
            FileNamer::UuidParquet { prefix: None },
            [StatsAgg::new("sum", Agg::sum(column_name!("id")))],
        )?
        .with_target_rows_per_file(NonZero::new(2).unwrap());
        let plan = PlanBuilder::write_multi_parquet_files(inputs, write)?.build()?;

        // WHEN: the later file's statistics fail after the earlier group was serialized.
        let result = executor.eval_plan(plan);

        // THEN: no file has been published.
        assert_result_error_with_message(result, "overflow");
        assert_eq!(executor.storage.list_from(&base, None)?.count(), 0);
        Ok(())
    }

    #[rstest]
    #[case::no_prefix(FileNamer::UuidParquet { prefix: None }, "")]
    #[case::sidecar(FileNamer::for_sidecar(7), "00000000000000000007.checkpoint.")]
    fn write_multi_parquet_files_serialized_namer_uses_nested_base(
        #[case] file_namer: FileNamer,
        #[case] expected_prefix: &str,
        #[values(false, true)] in_memory: bool,
    ) -> KernelResult<()> {
        // GIVEN: cloned writers using a serialized naming strategy and an escaped output directory.
        let dir = tempfile::tempdir()?;
        let base = if in_memory {
            Url::parse("memory:///files/")?
        } else {
            Url::from_directory_path(dir.path()).unwrap()
        };
        let executor = SyncPlanExecutor::new(in_memory.then(|| Arc::new(InMemory::new()) as _));
        let schema = schema_ref! { not_null "id": LONG };
        let base = base.join("nested%20files/output/")?;
        let config = proto_plan::FileNamer::from(&file_namer).encode_to_vec();
        let decoded =
            proto_plan::FileNamer::decode(config.as_slice()).map_err(KernelError::generic_err)?;
        let write =
            WriteMultiParquetFiles::try_new(schema.clone(), base.clone(), decoded.try_into()?, [])?;
        let first = PlanBuilder::write_multi_parquet_files(
            [PlanBuilder::values(
                schema.clone(),
                vec![vec![1i64.into()]],
            )?],
            write.clone(),
        )?;
        let second = PlanBuilder::write_multi_parquet_files(
            [PlanBuilder::values(
                schema.clone(),
                vec![vec![2i64.into()]],
            )?],
            write,
        )?;
        // WHEN: both writers execute and one writer has two consumers.
        let plan = PlanBuilder::union_all([first.clone(), first, second])?.build()?;
        let actual = executor.eval_plan(plan)?;
        // THEN: fresh names retain the prefix under the nested base and identify readable files.
        let stored = executor
            .storage
            .list_from(&base, None)?
            .collect::<KernelResult<Vec<_>>>()?;
        assert_eq!(stored.len(), 2);
        let mut names = actual
            .iter()
            .flat_map(|batch| {
                batch["file_name"]
                    .as_string::<i32>()
                    .iter()
                    .map(|s| s.unwrap().to_owned())
            })
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(names.len(), 3);
        names.dedup();
        assert_eq!(names.len(), 2);
        for name in names {
            let uuid = name
                .strip_prefix(expected_prefix)
                .unwrap()
                .strip_suffix(".parquet")
                .unwrap();
            Uuid::parse_str(uuid).unwrap();
            assert!(
                stored
                    .iter()
                    .any(|meta| meta.location == base.join(&name).unwrap())
            );
        }
        let scan = PlanBuilder::scan_parquet(stored, &[], schema)?.build()?;
        assert_batches_sorted_eq!(
            ["+----+", "| id |", "+----+", "| 1  |", "| 2  |", "+----+"].as_slice(),
            &executor.eval_plan(scan)?
        );
        Ok(())
    }

    #[rstest]
    #[case::file("files", None, "base URL must be hierarchical")]
    #[case::query("files/?x", None, "base URL must be hierarchical")]
    #[case::fragment("files/#x", None, "base URL must be hierarchical")]
    #[case::opaque("data:files/", None, "base URL must be hierarchical")]
    #[case::parent_prefix("files/", Some("../"), "'.' or '..' segment")]
    #[case::absolute_prefix("files/", Some("file:///"), "nonempty relative file path")]
    #[case::root_prefix("files/", Some("/"), "must not start with '/'")]
    #[case::query_prefix("files/", Some("part?"), "nonempty relative file path")]
    #[case::fragment_prefix("files/", Some("part#"), "nonempty relative file path")]
    #[case::backslash_prefix("files/", Some("part\\"), "separate path segments")]
    fn write_multi_parquet_files_invalid_destination_leaves_storage_untouched(
        #[case] base_url: &str,
        #[case] prefix: Option<&str>,
        #[case] expected_error: &str,
        #[values(false, true)] in_memory: bool,
    ) -> KernelResult<()> {
        // GIVEN: an invalid base URL or naming prefix.
        let dir = tempfile::tempdir()?;
        let root = if in_memory {
            Url::parse("memory:///test-root/")?
        } else {
            Url::from_directory_path(dir.path()).unwrap()
        };
        let executor = SyncPlanExecutor::new(in_memory.then(|| Arc::new(InMemory::new()) as _));
        let schema = schema_ref! { not_null "id": LONG };
        let input = PlanBuilder::values(schema.clone(), vec![vec![1i64.into()]])?;
        // WHEN: construction checks the base, and execution checks the generated file path.
        let result = WriteMultiParquetFiles::try_new(
            schema,
            root.join(base_url)?,
            FileNamer::UuidParquet {
                prefix: prefix.map(str::to_owned),
            },
            [],
        )
        .and_then(|write| {
            let plan = PlanBuilder::write_multi_parquet_files([input], write)?.build()?;
            executor.eval_plan(plan)
        });
        // THEN: the error is returned before any file is published.
        assert_result_error_with_message(result, expected_error);
        assert_eq!(executor.storage.list_from(&root, None)?.count(), 0);
        Ok(())
    }

    #[rustfmt::skip]
    #[rstest]
    #[case::scalar_without_stats(
        (&["amount"][..], vec![]),
        &[
            "+--------+",
            "| amount |",
            "+--------+",
            "|        |",
            "|        |",
            "| 10     |",
            "| 10     |",
            "+--------+",
        ],
        &[],
    )]
    #[case::struct_with_count(
        (&["amount", "stats"][..], vec![StatsAgg::new("count", Agg::CountStar)]),
        &[
            "+--------+-----------------+",
            "| amount | stats           |",
            "+--------+-----------------+",
            "|        |                 |",
            "|        |                 |",
            "| 10     | {numRecords: 2} |",
            "| 10     | {numRecords: 2} |",
            "+--------+-----------------+",
        ],
        &[
            "+-------+",
            "| count |",
            "+-------+",
            "| 4     |",
            "+-------+",
        ],
    )]
    #[case::nested_with_scalar_and_struct_stats(
        (
            &["amount", "stats", "items", "region"][..],
            vec![
                StatsAgg::new("count", Agg::CountStar),
                StatsAgg::new("amount_count", Agg::count(column_name!("amount"))),
                StatsAgg::new("amount_sum", Agg::sum(column_name!("amount"))),
                StatsAgg::new("region_count", Agg::count(column_name!("region"))),
                StatsAgg::new("first_stats", Agg::first_non_null(column_name!("stats"))),
            ],
        ),
        &[
            "+--------+-----------------+----------------------+--------+",
            "| amount | stats           | items                | region |",
            "+--------+-----------------+----------------------+--------+",
            "|        |                 |                      | FR     |",
            "|        |                 |                      | FR     |",
            "| 10     | {numRecords: 2} | {x: [{number: 1}, ]} | US     |",
            "| 10     | {numRecords: 2} | {x: [{number: 1}, ]} | US     |",
            "+--------+-----------------+----------------------+--------+",
        ],
        &[
            "+-------+--------------+------------+--------------+-----------------+",
            "| count | amount_count | amount_sum | region_count | first_stats     |",
            "+-------+--------------+------------+--------------+-----------------+",
            "| 4     | 2            | 20         | 4            | {numRecords: 2} |",
            "+-------+--------------+------------+--------------+-----------------+",
        ],
    )]
    fn write_parquet_writes_all_columns_and_preserves_struct_stats(
        #[case] input: (&[&str], Vec<StatsAgg>),
        #[case] expected_write: &[&str],
        #[case] expected_stats: &[&str],
        #[values(false, true)] input_has_field_ids: bool,
        #[values(false, true)] multiple_files: bool,
        #[values(
            (None, Compression::UNCOMPRESSED),
            (Some(ParquetCompressionCodec::Uncompressed), Compression::UNCOMPRESSED),
            (Some(ParquetCompressionCodec::Snappy), Compression::SNAPPY),
            (Some(ParquetCompressionCodec::Gzip), Compression::GZIP(Default::default())),
            (Some(ParquetCompressionCodec::Lz4), Compression::LZ4),
            (Some(ParquetCompressionCodec::Lz4Raw), Compression::LZ4_RAW),
            (Some(ParquetCompressionCodec::Zstd), Compression::ZSTD(Default::default())),
        )] codec: (Option<ParquetCompressionCodec>, Compression),
        #[values(
            (None, PageType::DATA_PAGE),
            (Some(ParquetDataPageFormat::DataPageV1), PageType::DATA_PAGE),
            (Some(ParquetDataPageFormat::DataPageV2), PageType::DATA_PAGE_V2),
        )] page_format: (Option<ParquetDataPageFormat>, PageType),
    ) -> KernelResult<()> {
        // GIVEN: populated nested inputs, physical field metadata and optional Parquet settings.
        let (schema_fields, stats_agg) = input;
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let path = Url::parse("memory:///output.parquet")?;
        let stats_type = |with_ids: bool| schema! {
            (StructField::nullable("numRecords", DataType::LONG)
                .with_metadata(with_ids.then_some(("parquet.field.id", 2i64)))),
        };
        let items_type = |with_ids: bool| MapType::new(DataType::STRING, ArrayType::new(schema! {
            (StructField::not_null("number", DataType::LONG)
                .with_metadata([("numeric", 7i64)])
                .add_metadata(with_ids.then_some(("parquet.field.id", 7i64)))),
        }, true), true);
        let input_schema = schema_ref! {
            nullable "amount": LONG,
            nullable "stats": (stats_type(input_has_field_ids)),
            nullable "items": (items_type(input_has_field_ids)),
            nullable "region": STRING,
        }.project(schema_fields)?;
        let write_schema = schema_ref! {
            (StructField::nullable("amount", DataType::LONG)
                .with_metadata([("parquet.field.id", 1i64)])),
            (StructField::nullable("stats", stats_type(true))
                .with_metadata([("parquet.field.id", 3i64)])),
            (StructField::nullable("items", items_type(true)).with_metadata([("delta.columnMapping.nested.ids",
                MetadataValue::Other(serde_json::json!({
                    "items.key": 4, "items.value": 5, "items.value.element": 6,
                })),
            )])),
            nullable "region": STRING,
        }.project(schema_fields)?;
        let batch = parse_json_impl(&StringArray::from(vec![
            r#"{"amount":10,"stats":{"numRecords":2},"items":{"x":[{"number":1},null]},"region":"US"}"#,
            r#"{"region":"FR"}"#,
        ]), input_schema.clone())?;
        let rows = PlanBuilder::relation_source(executor.create_ref("rows", input_schema, batch)?);
        // WHEN: either generic writer executes with the requested physical options.
        let plan = if multiple_files {
            let mut write = WriteMultiParquetFiles::try_new(
                write_schema,
                Url::parse("memory:///")?,
                FileNamer::UuidParquet { prefix: None },
                stats_agg,
            )?;
            if let Some(codec) = codec.0 { write = write.with_compression_codec(codec); }
            if let Some(format) = page_format.0 { write = write.with_data_page_format(format); }
            PlanBuilder::write_multi_parquet_files(
                [rows.clone(), rows],
                write,
            )?
            .project_patch(|patch| patch.drop("file_name"))?
        } else {
            let mut write = WriteParquet::new(write_schema, path.clone()).with_stats_agg(stats_agg);
            if let Some(codec) = codec.0 { write = write.with_compression_codec(codec); }
            if let Some(format) = page_format.0 { write = write.with_data_page_format(format); }
            PlanBuilder::write_parquet(
                [rows.clone(), rows],
                write,
            )?
        }
        .build()?;
        // THEN: decoded values, statistics, schema and field IDs survive the codec/page selection.
        write_and_check_output(&executor, plan, expected_write, expected_stats)?;
        let file = executor.storage.list_from(&Url::parse("memory:///")?, None)?
            .exactly_one().unwrap_or_else(|_| panic!("expected one output file"))?;
        let bytes = get_bytes(executor.storage.store(), &file.location)?;
        assert_parquet_physical_options(bytes.clone(), codec.1, page_format.1)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
        let fields = reader.parquet_schema().root_schema().get_fields();
        assert_eq!(fields.len(), schema_fields.len());
        assert_eq!(fields[0].get_basic_info().id(), 1);
        if let Some(stats) = fields.get(1) {
            assert_eq!(stats.get_basic_info().id(), 3);
            assert_eq!(stats.get_fields()[0].get_basic_info().id(), 2);
        }
        if let Some(items) = fields.get(2) {
            assert_eq!(items.get_basic_info().logical_type_ref(), Some(&LogicalType::Map));
            let entries = items.get_fields()[0].get_fields();
            assert_eq!(entries[0].get_basic_info().id(), 4);
            assert_eq!(
                entries[0].get_basic_info().logical_type_ref(), Some(&LogicalType::String),
            );
            assert_eq!(entries[1].get_basic_info().id(), 5);
            assert_eq!(
                entries[1].get_basic_info().logical_type_ref(), Some(&LogicalType::List),
            );
            let element = &entries[1].get_fields()[0].get_fields()[0];
            assert_eq!(element.get_basic_info().id(), 6);
            assert_eq!(element.get_fields()[0].get_basic_info().id(), 7);
        }
        if let Some(region) = fields.get(3) {
            assert_eq!(region.get_basic_info().logical_type_ref(), Some(&LogicalType::String));
        }
        Ok(())
    }

    fn assert_parquet_physical_options(
        bytes: Bytes,
        compression: Compression,
        page_type: PageType,
    ) -> KernelResult<()> {
        let reader = SerializedFileReader::new(bytes)?;
        for index in 0..reader.num_row_groups() {
            let group = reader.get_row_group(index)?;
            for column in 0..group.num_columns() {
                assert_eq!(group.metadata().column(column).compression(), compression);
                let mut pages = group.get_column_page_reader(column)?;
                let mut data_pages = 0;
                while let Some(page) = pages.get_next_page()? {
                    if page.page_type() != PageType::DICTIONARY_PAGE {
                        assert_eq!(page.page_type(), page_type);
                        data_pages += 1;
                    }
                }
                assert!(data_pages > 0, "populated column must contain a data page");
            }
        }
        assert!(reader.num_row_groups() > 0);
        Ok(())
    }

    #[rustfmt::skip]
    #[rstest]
    #[case::populated_first(false, &[
        "+----+-------+",
        "| id | score |",
        "+----+-------+",
        "| 1  | 7     |",
        "| 1  | 7     |",
        "+----+-------+",
    ])]
    #[case::empty_first(true, &[
        "+----+-------+",
        "| id | score |",
        "+----+-------+",
        "| 1  | 7     |",
        "+----+-------+",
    ])]
    fn write_parquet_statistics_match_the_declared_schema(
        #[case] empty_first: bool,
        #[case] expected_rows: &[&str],
        #[values(false, true)] different_metadata: bool,
        #[values(false, true)] multiple_files: bool,
    ) -> KernelResult<()> {
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let path = Url::parse("memory:///output.parquet")?;
        let input = |tag| {
            PlanBuilder::values(
                schema_ref! {
                    nullable "id": LONG,
                    (StructField::nullable("score", DataType::LONG).with_metadata([("tag", tag)])),
                },
                vec![vec![1i64.into(), 7i64.into()]],
            )
        };
        let first = input("A")?.filter(if empty_first {
            Predicate::FALSE
        } else {
            Predicate::TRUE
        })?;
        let inputs = [first, input(if different_metadata { "B" } else { "A" })?];
        let schema = schema_ref! { nullable "id": LONG, nullable "score": LONG };
        let stats = [StatsAgg::new("peak", Agg::max(column_name!("score")))];
        let write = if multiple_files {
            PlanBuilder::write_multi_parquet_files(
                inputs,
                WriteMultiParquetFiles::try_new(
                    schema,
                    Url::parse("memory:///")?,
                    FileNamer::UuidParquet { prefix: None },
                    stats,
                )?,
            ).and_then(|plan| plan.project_patch(|patch| patch.drop("file_name")))
        } else {
            PlanBuilder::write_parquet(inputs, WriteParquet::new(schema, path.clone()).with_stats_agg(stats))
        };
        if different_metadata {
            assert_result_error_with_message(write, "statistics must match every input");
            assert_eq!(executor.storage.list_from(&Url::parse("memory:///")?, None)?.count(), 0);
        } else {
            let expected_stats = &[
                "+------+",
                "| peak |",
                "+------+",
                "| 7    |",
                "+------+",
            ];
            write_and_check_output(&executor, write?.build()?, expected_rows, expected_stats)?;
        }
        Ok(())
    }

    #[rustfmt::skip]
    #[rstest]
    #[case::valid(
        r#"{"file":{"uri":"data.bin","size":3,"checksum":"CRC32:12345678"}}"#, None,
        &[
            "+----------------------------------------------------------------------------------------+",
            "| file                                                                                   |",
            "+----------------------------------------------------------------------------------------+",
            "| {uri: data.bin, offset: , size: 3, content_type: , checksum: CRC32:12345678, inline: } |",
            "+----------------------------------------------------------------------------------------+",
        ],
    )]
    #[case::null(r#"{}"#, None, &[
        "+------+",
        "| file |",
        "+------+",
        "|      |",
        "+------+",
    ])]
    #[case::missing_locator(r#"{"file":{"size":0}}"#, Some("neither `uri` nor `inline` is set"), &[])]
    #[case::negative_size(r#"{"file":{"uri":"data.bin","size":-1}}"#, Some("`size` is negative"), &[])]
    #[case::malformed_checksum(r#"{"file":{"uri":"data.bin","size":3,"checksum":"MD5:xyz"}}"#, Some("`checksum` digest"), &[])]
    fn write_parquet_validates_file_values_and_preserves_annotation(
        #[case] file: &str,
        #[case] problem: Option<&str>,
        #[case] expected_file: &[&str],
        #[values(false, true)] valid_prefix: bool,
        #[values(false, true)] multiple_files: bool,
        #[values(
            None, Some(ParquetDataPageFormat::DataPageV1), Some(ParquetDataPageFormat::DataPageV2),
        )]
        page_format: Option<ParquetDataPageFormat>,
    ) -> KernelResult<()> {
        // GIVEN: FILE values and physical field IDs with optional compression and page format.
        let executor = SyncPlanExecutor::new(Some(Arc::new(InMemory::new())));
        let base = Url::parse("memory:///")?;
        let path = base.join("output.parquet")?;
        let original = Bytes::from_static(b"original contents");
        executor.storage.put(&path, original.clone(), false)?;
        let schema = schema_ref! {
            (StructField::nullable("file", DataType::file_type())
                .with_metadata([("parquet.field.id", 10i64)])),
        };
        let batch = parse_json_impl(&StringArray::from(vec![file]), schema.clone())?;
        let prefix = parse_json_impl(&StringArray::from(vec!["{}"]), schema.clone())?;
        let inputs = [&prefix, &batch]
            .into_iter()
            .skip(usize::from(!valid_prefix))
            .map(|batch| {
                executor
                    .create_ref("file", schema.clone(), batch.clone())
                    .map(PlanBuilder::relation_source)
            })
            .collect::<KernelResult<Vec<_>>>()?;
        // WHEN: either writer validates and persists the FILE-annotated schema.
        let write = if multiple_files {
            let mut write = WriteMultiParquetFiles::try_new(
                schema.clone(),
                base.clone(),
                FileNamer::UuidParquet { prefix: None },
                [],
            )?.with_target_rows_per_file(NonZero::new(1).unwrap());
            if let Some(format) = page_format {
                write = write.with_compression_codec(ParquetCompressionCodec::Snappy)
                    .with_data_page_format(format);
            }
            PlanBuilder::write_multi_parquet_files(
                inputs,
                write,
            )?
            .project_patch(|patch| patch.drop("file_name"))?
        } else {
            let mut write = WriteParquet::new(schema.clone(), path.clone()).with_overwrite(true);
            if let Some(format) = page_format {
                write = write.with_compression_codec(ParquetCompressionCodec::Snappy)
                    .with_data_page_format(format);
            }
            PlanBuilder::write_parquet(
                inputs,
                write,
            )?
        }
        .project_file_meta()?
        .build()?;
        let result = executor.execute_plan_into::<Vec<FileMeta>>(write);
        // THEN: invalid values leave storage untouched; valid values retain FILE and field IDs.
        let problem = if cfg!(feature = "arrow-60") {
            problem
        } else {
            Some("requires the `arrow-60` feature")
        };
        if let Some(problem) = problem {
            let error = result.expect_err("FILE write must fail");
            assert!(error.to_string().contains(problem), "{error}");
            assert_eq!(get_bytes(executor.storage.store(), &path)?, original);
            assert_eq!(executor.storage.list_from(&base, None)?.count(), 1);
            return Ok(());
        }
        assert!(!expected_file.is_empty());
        #[cfg(feature = "arrow-60")]
        {
            let files = result?;
            for file in &files {
                let bytes = get_bytes(executor.storage.store(), &file.location)?;
                assert_parquet_physical_options(
                    bytes.clone(),
                    if page_format.is_some() {
                        Compression::SNAPPY
                    } else { Compression::UNCOMPRESSED },
                    if page_format == Some(ParquetDataPageFormat::DataPageV2) {
                        PageType::DATA_PAGE_V2
                    } else { PageType::DATA_PAGE },
                )?;
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
                let groups = file_groups(reader.parquet_schema().root_schema());
                assert_eq!(groups.len(), 1);
                assert_eq!(groups[0].path, "file");
                assert_eq!(groups[0].id, Some(10));
                assert_eq!(
                    groups[0].sub_field_ids,
                    (11..17).map(Some).collect::<Vec<_>>()
                );
            }
            let scan = PlanBuilder::scan_parquet(files, &[], schema)?.build()?;
            let batches = executor.eval_plan(scan)?;
            for actual in &batches {
                assert_eq!(actual.schema(), batch.schema());
            }
            let actual = concat_batches(&batch.schema(), &batches)?;
            assert_eq!(actual.num_rows(), 1 + usize::from(valid_prefix));
            if valid_prefix { assert!(actual["file"].is_null(0)); }
            assert_batches_sorted_eq!(expected_file, &[actual.slice(usize::from(valid_prefix), 1)]);
        }
        Ok(())
    }

    #[test]
    fn create_ref_checks_batch_schema_and_shares_the_relation_with_clones() -> KernelResult<()> {
        // GIVEN: two handles to an executor and a batch to retain.
        let executor = SyncPlanExecutor::default();
        let reader = executor.clone();
        let schema = schema_ref! { nullable "id": LONG };
        let batch = RecordBatch::try_new(
            Arc::new(schema.as_ref().try_into_arrow()?),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )?;

        // WHEN: the caller supplies a different schema.
        let wrong_schema = schema_ref! { nullable "other": LONG };
        let error = executor
            .create_ref("arrow-batch", wrong_schema, batch.clone())
            .expect_err("a mismatched schema must be rejected");
        // THEN: the executor reports the mismatch.
        assert!(
            error
                .to_string()
                .contains("record batch schema does not match")
        );

        // WHEN: the caller retains the batch with its actual schema and drops the writer.
        let relation_ref = executor.create_ref("arrow-batch", schema, batch.clone())?;
        assert!(relation_ref.id().starts_with("arrow-batch-"));
        drop(executor);

        // THEN: the surviving clone can still read the original batch.
        let query = PlanBuilder::relation_source(relation_ref).build()?;
        let batches: Vec<RecordBatch> = reader
            .execute_op(Operation::QueryPlan(query))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<_>>()?;
        assert_eq!(batches, vec![batch]);
        Ok(())
    }

    #[test]
    fn aggregate_respects_nested_parent_nulls_from_relation() -> KernelResult<()> {
        let schema = schema_ref! { nullable "nested": { nullable "value": LONG } };
        let nested = StructArray::new(
            vec![Arc::new(Field::new("value", ArrowDataType::Int64, true))].into(),
            vec![Arc::new(Int64Array::from(vec![99, 7]))],
            Some(NullBuffer::from(vec![false, true])),
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.as_ref().try_into_arrow()?),
            vec![Arc::new(nested)],
        )?;
        let executor = SyncPlanExecutor::default();
        let source = executor.create_ref("nested", schema, batch)?;

        let path = column_name!("nested.value");
        let aggregate = PlanBuilder::relation_source(source)
            .aggregate_ungrouped(|aggs| {
                aggs.aggregate_as(Agg::count(path.clone()), "count")
                    .aggregate_as(Agg::first_non_null(path.clone()), "first")
                    .aggregate_as(Agg::min(path.clone()), "min")
                    .aggregate_as(Agg::sum(path.clone()), "sum")
                    .aggregate_as(
                        Agg::min_non_null_by(path.clone(), path.clone(), path),
                        "selected",
                    )
            })?
            .build()?;
        let batches = executor.eval_plan(aggregate)?;
        let values: Vec<_> = batches[0]
            .columns()
            .iter()
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .next()
                    .unwrap()
            })
            .collect();
        assert_eq!(values, [Some(1), Some(7), Some(7), Some(7), Some(7)]);
        Ok(())
    }

    #[test]
    fn aggregate_respects_nested_parent_nulls_from_project() -> KernelResult<()> {
        let nested = Expression::struct_with_nullability_from(
            [col!("value")],
            Expression::from(Predicate::eq(col!("value"), lit(7i64))),
        );
        let plan = PlanBuilder::values(
            schema_ref! { not_null "value": LONG },
            vec![vec![99i64.into()], vec![7i64.into()]],
        )?
        .project(
            Expression::struct_from([nested]),
            schema_ref! { nullable "nested": { nullable "value": LONG } },
        )?
        .aggregate_ungrouped(|aggs| {
            aggs.aggregate_as(Agg::count(column_name!("nested.value")), "count")
                .aggregate_as(Agg::first_non_null(column_name!("nested.value")), "first")
        })?
        .build()?;
        let batches = SyncPlanExecutor::default().eval_plan(plan)?;
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let first = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.iter().collect::<Vec<_>>(), [Some(1)]);
        assert_eq!(first.iter().collect::<Vec<_>>(), [Some(7)]);
        Ok(())
    }

    #[test]
    fn filter_respects_nested_parent_nulls_from_relation() -> KernelResult<()> {
        let schema = schema_ref! { nullable "nested": { nullable "value": LONG } };
        let nested = StructArray::new(
            vec![Arc::new(Field::new("value", ArrowDataType::Int64, true))].into(),
            vec![Arc::new(Int64Array::from(vec![99, 7]))],
            Some(NullBuffer::from(vec![false, true])),
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.as_ref().try_into_arrow()?),
            vec![Arc::new(nested)],
        )?;
        let executor = SyncPlanExecutor::default();
        let source = executor.create_ref("nested", schema, batch)?;
        let plan = PlanBuilder::relation_source(source)
            .filter(Predicate::is_not_null(col!("nested.value")))?
            .project(
                Expression::struct_from([col!("nested.value")]),
                schema_ref! { nullable "value": LONG },
            )?
            .build()?;
        let output = executor.eval_plan(plan)?;
        let values = output[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some(7)]);
        Ok(())
    }

    #[test]
    fn typed_map_projects_aggregate_counts_and_bytes_as_strings() -> KernelResult<()> {
        // GIVEN: two file sizes whose aggregate values are computed during execution.
        let source = PlanBuilder::values(
            schema_ref! { not_null "size": LONG },
            vec![vec![3_i64.into()], vec![8_i64.into()]],
        )?
        .aggregate_ungrouped(|a| {
            a.aggregate_as(Agg::count_star(), "count")
                .aggregate_as(Agg::sum(column_name!("size")), "bytes")
        })?;
        let map_type = MapType::new(DataType::STRING, DataType::STRING, true);
        // WHEN: the aggregate columns become string values in a typed map.
        let plan = source
            .project(
                Expression::struct_from([Expression::map_from_entries(
                    map_type.clone(),
                    [
                        (
                            lit("numFiles"),
                            Expression::cast(col!("count"), DataType::STRING),
                        ),
                        (
                            lit("sizeInBytes"),
                            Expression::cast(col!("bytes"), DataType::STRING),
                        ),
                    ],
                )]),
                schema_ref! { not_null "tags": (map_type) },
            )?
            .build()?;
        let batches = SyncPlanExecutor::default()
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        // THEN: one present map holds the actual count and byte total, without type coercion.
        assert_eq!(batches.len(), 1);
        let map = batches[0].column(0).as_map();
        assert_eq!(map.null_count(), 0);
        assert_eq!(map.value_offsets(), &[0, 2]);
        assert_eq!(
            map.keys().as_string::<i32>().iter().collect::<Vec<_>>(),
            [Some("numFiles"), Some("sizeInBytes")]
        );
        assert_eq!(
            map.values().as_string::<i32>().iter().collect::<Vec<_>>(),
            [Some("2"), Some("11")]
        );
        Ok(())
    }

    #[rstest]
    fn typed_map_projects_present_runtime_entries(
        #[values(false, true)] nullable: bool,
    ) -> KernelResult<()> {
        // GIVEN: keys and values vary per row, with a numeric value requiring an explicit cast.
        let map_type = MapType::new(DataType::STRING, DataType::STRING, nullable);
        let source = PlanBuilder::values(
            schema_ref! { not_null "key": STRING, not_null "count": LONG },
            vec![
                vec!["first".into(), 3i64.into()],
                vec!["second".into(), 8i64.into()],
            ],
        )?;
        // WHEN: the sync executor projects a typed MAP without inferring its type from operands.
        let plan = source
            .project(
                Expression::struct_from([Expression::map_from_entries(
                    map_type.clone(),
                    [(
                        col!("key"),
                        Expression::cast(col!("count"), DataType::STRING),
                    )],
                )]),
                schema_ref! { not_null "tags": (map_type.clone()) },
            )?
            .build()?;
        let batches = SyncPlanExecutor::default()
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        // THEN: maps are present, retain declared nullability, and contain the runtime values.
        let map = batches[0].column(0).as_map();
        assert_eq!(map.null_count(), 0);
        assert_eq!(map.value_offsets(), &[0, 1, 2]);
        assert_eq!(
            map.keys().as_string::<i32>().iter().collect::<Vec<_>>(),
            [Some("first"), Some("second")]
        );
        assert_eq!(
            map.values().as_string::<i32>().iter().collect::<Vec<_>>(),
            [Some("3"), Some("8")]
        );
        assert_eq!(map.entries().fields()[1].is_nullable(), nullable);
        Ok(())
    }

    #[rstest]
    #[case::empty_nonnullable(false, true)]
    #[case::empty_nullable(true, true)]
    #[case::nullable_values(true, false)]
    fn typed_map_preserves_empty_and_nullable_values(
        #[case] nullable: bool,
        #[case] empty: bool,
    ) -> KernelResult<()> {
        // GIVEN: nullable runtime values, including a typed NULL, and an explicit MAP type.
        let map_type = MapType::new(DataType::STRING, DataType::STRING, nullable);
        let source = PlanBuilder::values(
            schema_ref! { not_null "key": STRING, nullable "value": STRING },
            vec![
                vec!["first".into(), Scalar::null(DataType::STRING)],
                vec!["second".into(), "present".into()],
            ],
        )?;
        let entries = if empty {
            vec![]
        } else {
            vec![(col!("key"), col!("value"))]
        };
        // WHEN: an empty or nullable MAP is projected for each row.
        let plan = source
            .project(
                Expression::struct_from([Expression::map_from_entries(map_type.clone(), entries)]),
                schema_ref! { not_null "tags": (map_type) },
            )?
            .build()?;
        let batches = SyncPlanExecutor::default()
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        // THEN: empty and nullable maps are present and retain their declared value nullability.
        let map = batches[0].column(0).as_map();
        assert_eq!(map.len(), 2);
        assert_eq!(map.null_count(), 0);
        assert_eq!(map.entries().fields()[1].is_nullable(), nullable);
        assert_eq!(
            map.value_offsets(),
            if empty { &[0, 0, 0] } else { &[0, 1, 2] }
        );
        if !empty {
            assert_eq!(
                map.values().as_string::<i32>().iter().collect::<Vec<_>>(),
                [None, Some("present")]
            );
        }
        Ok(())
    }

    #[rstest]
    #[case::wrong_key_type(lit(1), lit("value"), false, "Incorrect datatype")]
    #[case::wrong_value_type(lit("key"), col!("number"), false, "Incorrect datatype")]
    #[case::null_key(col!("null"), lit("value"), false, "declares non-nullable elements")]
    #[case::null_literal_key(
        null_lit(DataType::STRING),
        lit("value"),
        false,
        "declares non-nullable elements"
    )]
    #[case::literal_duplicate(
        lit("fixed"),
        lit("value"),
        true,
        "Map expression contains duplicate keys"
    )]
    #[case::runtime_duplicate(col!("key"), lit("value"), true, "Map expression contains duplicate keys")]
    #[case::forbidden_null_value(lit("key"), col!("null"), false, "declares non-nullable elements")]
    fn typed_map_rejects_invalid_runtime_entries(
        #[case] key: Expression,
        #[case] value: Expression,
        #[case] extra: bool,
        #[case] expected_error: &str,
    ) -> KernelResult<()> {
        // GIVEN: invalid producer input with a strict string-to-string declaration.
        let source = PlanBuilder::values(
            schema_ref! { not_null "key": STRING, nullable "null": STRING, not_null "number": LONG },
            vec![
                vec!["other".into(), Scalar::null(DataType::STRING), 3i64.into()],
                vec!["fixed".into(), Scalar::null(DataType::STRING), 8i64.into()],
            ],
        )?;
        let map_type = MapType::new(DataType::STRING, DataType::STRING, false);
        let mut entries = vec![(key, value)];
        if extra {
            entries.push((lit("fixed"), lit("second")));
        }
        let plan = source
            .project(
                Expression::struct_from([Expression::map_from_entries(map_type.clone(), entries)]),
                schema_ref! { not_null "tags": (map_type) },
            )?
            .build()?;
        // WHEN: the reference executor evaluates the invalid MAP.
        let result = SyncPlanExecutor::default().execute_op(Operation::QueryPlan(plan));
        // THEN: invalid construction fails instead of producing corrupt tags or coercing input.
        assert_result_error_with_message(result, expected_error);
        Ok(())
    }

    #[rstest]
    #[case::non_map(DataType::STRING)]
    #[case::wrong_declared_key(MapType::new(DataType::LONG, DataType::STRING, true).into())]
    #[case::wrong_declared_value(MapType::new(DataType::STRING, DataType::LONG, true).into())]
    #[case::wrong_declared_nullability(MapType::new(DataType::STRING, DataType::STRING, false).into())]
    fn typed_map_rejects_incompatible_projection_type(
        #[case] output: DataType,
    ) -> KernelResult<()> {
        // GIVEN: the requested projection type disagrees with the MAP declaration.
        let source =
            PlanBuilder::values(schema_ref! { not_null "id": LONG }, vec![vec![1i64.into()]])?;
        let plan = source
            .project(
                Expression::struct_from([Expression::map_from_entries(
                    MapType::new(DataType::STRING, DataType::STRING, true),
                    [(lit("key"), lit("value"))],
                )]),
                schema_ref! { not_null "tags": (output) },
            )?
            .build()?;
        // WHEN: the reference executor evaluates the projection.
        let result = SyncPlanExecutor::default().execute_op(Operation::QueryPlan(plan));
        // THEN: it rejects the incompatible type rather than silently changing the declaration.
        assert_result_error_with_message(
            result,
            "Map result type does not match its declared map type",
        );
        Ok(())
    }

    #[test]
    fn project_parse_json_preserves_null_root_and_coalesce_fallback() -> KernelResult<()> {
        let stats_schema = schema_ref! { nullable "numRecords": LONG };
        let output_schema = schema_ref! { nullable "stats_parsed": (stats_schema.clone()) };
        let plan = PlanBuilder::values(
            schema_ref! { nullable "stats": STRING },
            vec![
                vec![Scalar::null(DataType::STRING)],
                vec!["{}".into()],
                vec![r#"{"numRecords":7}"#.into()],
            ],
        )?
        .project(
            Expression::struct_from([Expression::parse_json(col!("stats"), stats_schema.clone())]),
            output_schema,
        )?
        .project(
            Expression::struct_from([
                col!("stats_parsed"),
                Predicate::is_null(col!("stats_parsed")).into(),
                Expression::coalesce([
                    col!("stats_parsed"),
                    Expression::parse_json(lit(r#"{"numRecords":42}"#), stats_schema.clone()),
                ]),
            ]),
            schema_ref! {
                nullable "parsed": (stats_schema.clone()),
                not_null "missing": BOOLEAN,
                nullable "with_fallback": (stats_schema),
            },
        )?
        .build()?;
        let batches = SyncPlanExecutor::default().eval_plan(plan)?;
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 3);
        let parsed = batch.column(0).as_struct();
        assert_eq!(parsed.null_count(), 1);
        assert!(parsed.is_null(0));
        assert_eq!(
            parsed.column(0).as_ref(),
            &Int64Array::from(vec![None, None, Some(7)]),
        );
        assert_eq!(
            batch.column(1).as_ref(),
            &BooleanArray::from(vec![true, false, false]),
        );
        let with_fallback = batch.column(2).as_struct();
        assert_eq!(with_fallback.null_count(), 0);
        assert_eq!(
            with_fallback.column(0).as_ref(),
            &Int64Array::from(vec![Some(42), None, Some(7)]),
        );
        Ok(())
    }

    /// A top-level CASE guard nulls every output field while a nested CASE guard nulls only
    /// its own struct. For `(keep, nested_keep, value) = (true, false, 10)`, the result is
    /// `(10, true, NULL, NULL)`; a FALSE or NULL `keep` produces an all-NULL row.
    #[test]
    fn project_preserves_root_nulls_and_nested_guard_scope() -> KernelResult<()> {
        let output_schema = schema_ref! {
            nullable "value": LONG,
            nullable "keep": BOOLEAN,
            nullable "nested": { nullable "value": LONG },
            nullable "nothing": VOID,
        };
        let nested = Expression::struct_with_nullability_from([col!("value")], col!("nested_keep"));
        let plan = PlanBuilder::values(
            schema_ref! {
                nullable "keep": BOOLEAN,
                nullable "nested_keep": BOOLEAN,
                not_null "value": LONG,
            },
            vec![
                vec![true.into(), true.into(), 7i64.into()],
                vec![false.into(), true.into(), 8i64.into()],
                vec![Scalar::null(DataType::BOOLEAN), true.into(), 9i64.into()],
                vec![true.into(), false.into(), 10i64.into()],
                vec![true.into(), Scalar::null(DataType::BOOLEAN), 11i64.into()],
            ],
        )?
        .project(
            Expression::struct_with_nullability_from(
                [
                    col!("value"),
                    col!("keep"),
                    nested,
                    null_lit(DataType::VOID),
                ],
                col!("keep"),
            ),
            output_schema.clone(),
        )?
        .build()?;
        let batches = SyncPlanExecutor::default()
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 5);
        assert_eq!(
            batch.schema().as_ref(),
            &output_schema.as_ref().try_into_arrow()?
        );
        assert_eq!(
            batch.column(0).as_ref(),
            &Int64Array::from(vec![Some(7), None, None, Some(10), Some(11)])
        );
        assert_eq!(
            batch.column(1).as_ref(),
            &BooleanArray::from(vec![Some(true), None, None, Some(true), Some(true)])
        );
        let nested = batch
            .column(2)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(
            (0..5).map(|row| nested.is_valid(row)).collect::<Vec<_>>(),
            [true, false, false, false, false]
        );
        assert_eq!(
            nested.column(0).as_ref(),
            &Int64Array::from(vec![Some(7), None, None, None, None])
        );
        assert_eq!(batch.column(3).logical_null_count(), 5);
        Ok(())
    }

    #[test]
    fn project_returns_logical_values_from_nullable_struct() -> KernelResult<()> {
        let nested = Expression::struct_with_nullability_from(
            [col!("value")],
            Expression::from(Predicate::eq(col!("value"), lit(7i64))),
        );
        let plan = PlanBuilder::values(
            schema_ref! { not_null "value": LONG },
            vec![vec![99i64.into()], vec![7i64.into()]],
        )?
        .project(
            Expression::struct_from([nested]),
            schema_ref! { nullable "nested": { nullable "value": LONG } },
        )?
        .project(
            Expression::struct_from([col!("nested.value")]),
            schema_ref! { nullable "value": LONG },
        )?
        .build()?;
        let output = SyncPlanExecutor::default().eval_plan(plan)?;
        let values = output[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [None, Some(7)]);
        Ok(())
    }

    #[test]
    fn executor_rejects_batches_that_differ_from_plan_schema() -> KernelResult<()> {
        let executor = SyncPlanExecutor::default();
        let batch_schema = schema_ref! { nullable "id": LONG };
        let mut plan = PlanBuilder::values(batch_schema, vec![vec![1i64.into()]])?.build()?;
        plan.schema = schema_ref! { nullable "other": LONG };

        let error = executor
            .execute_and_retain("wrong-schema", plan)
            .expect_err("a mismatched plan schema must be rejected");
        assert!(
            error
                .to_string()
                .contains("record batch schema does not match")
        );
        assert!(executor.relation_store.lock().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn executor_retains_and_reuses_filtered_relations() -> KernelResult<()> {
        let executor = SyncPlanExecutor::default();
        let schema = schema_ref! { nullable "id": LONG };
        let source = PlanBuilder::values(
            schema.clone(),
            vec![vec![1i64.into()], vec![2i64.into()], vec![3i64.into()]],
        )?
        .filter(Predicate::from_expr(expr!(col("id") > 1i64)))?
        .build()?;
        let first = executor.execute_and_retain("filtered", source)?;
        assert_eq!(first.schema(), &schema);
        assert!(first.id().starts_with("filtered-"));

        let second_source = PlanBuilder::relation_source(first.clone())
            .filter(Predicate::from_expr(expr!(col("id") < 3i64)))?
            .build()?;
        let second = executor.execute_and_retain("refiltered", second_source)?;
        assert_ne!(first.id(), second.id());
        assert_eq!(second.schema(), &schema);

        let query = PlanBuilder::relation_source(second).build()?;
        let batches: Vec<RecordBatch> = executor
            .execute_op(Operation::QueryPlan(query))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<_>>()?;
        assert_eq!(batches.len(), 1);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.len(), 1);
        assert_eq!(ids.value(0), 2);
        Ok(())
    }

    #[test]
    fn executors_isolate_relations_and_release_batches_on_drop() -> KernelResult<()> {
        // GIVEN: separate executors retain different rows under the same debug name.
        let first_executor = SyncPlanExecutor::default();
        let second_executor = SyncPlanExecutor::default();
        let schema = schema_ref! { nullable "id": LONG };
        let first = first_executor.execute_and_retain(
            "shared",
            PlanBuilder::values(schema.clone(), vec![vec![1i64.into()]])?.build()?,
        )?;
        let second = second_executor.execute_and_retain(
            "shared",
            PlanBuilder::values(schema.clone(), vec![vec![2i64.into()]])?.build()?,
        )?;
        assert_ne!(first.id(), second.id());

        // WHEN: the second executor tries to read the first executor's relation.
        let foreign = PlanBuilder::relation_source(first.clone()).build()?;
        let error = second_executor
            .execute_op(Operation::QueryPlan(foreign))
            .err()
            .expect("an executor must reject another executor's relation");
        // THEN: the foreign ref cannot resolve to the second executor's rows.
        assert!(error.to_string().contains("unknown relation id"));

        // WHEN: the first executor is dropped while both relation handles still exist.
        let weak_column = {
            let retained_relations = first_executor.relation_store.lock().unwrap();
            let batch = &retained_relations.get(first.id()).unwrap().batches[0];
            Arc::downgrade(batch.column(0))
        };
        drop(first_executor);

        // THEN: its batches are released and the second executor can still read its own relation.
        assert!(weak_column.upgrade().is_none());

        let query = PlanBuilder::relation_source(second).build()?;
        let batches: Vec<RecordBatch> = second_executor
            .execute_op(Operation::QueryPlan(query))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<_>>()?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        Ok(())
    }

    #[test]
    fn executor_rejects_relation_ref_with_wrong_schema() -> KernelResult<()> {
        let executor = SyncPlanExecutor::default();
        let schema = schema_ref! { nullable "id": LONG };
        let retained = executor.execute_and_retain(
            "wrong-schema",
            PlanBuilder::values(schema, vec![vec![1i64.into()]])?.build()?,
        )?;
        let wrong_schema = schema_ref! { nullable "other": LONG };
        let query =
            PlanBuilder::relation_source(RelationRef::new(retained.id(), wrong_schema)).build()?;
        let error = executor
            .execute_op(Operation::QueryPlan(query))
            .err()
            .expect("a relation ref with the wrong schema must fail");
        assert!(error.to_string().contains("schema does not match"));
        Ok(())
    }

    #[test]
    fn executor_retains_empty_relation_with_schema() -> KernelResult<()> {
        let executor = SyncPlanExecutor::default();
        let schema = schema_ref! { nullable "id": LONG };
        let empty = PlanBuilder::values(schema.clone(), vec![])?.build()?;
        let retained = executor.execute_and_retain("empty", empty)?;
        assert_eq!(retained.schema(), &schema);

        let query = PlanBuilder::relation_source(retained).build()?;
        let batches: Vec<RecordBatch> = executor
            .execute_op(Operation::QueryPlan(query))?
            .into_data()?
            .map(|data| data.try_into_record_batch())
            .collect::<KernelResult<_>>()?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        Ok(())
    }

    #[test]
    fn encode_keys_as_rows_synthesizes_empty_keys_when_ungrouped() -> KernelResult<()> {
        let batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])?;
        let keys = encode_keys_as_rows(&batch, &[])?;
        assert_eq!(keys.len(), 3);
        assert!(keys.iter().all(|key| key == &keys[0]));
        Ok(())
    }

    fn null_dv() -> Scalar {
        Scalar::null(DeletionVectorDescriptor::to_schema())
    }

    fn present_dv() -> Scalar {
        Scalar::Struct(
            StructData::try_new(
                DeletionVectorDescriptor::schema_ref().clone(),
                vec![
                    Scalar::from("i"),
                    Scalar::from("inline"),
                    Scalar::Null(DataType::INTEGER),
                    Scalar::from(1_i32),
                    Scalar::from(1_i64),
                ],
            )
            .unwrap(),
        )
    }

    fn dynamic_scan_files_result(
        path: Scalar,
        size: Scalar,
        last_modified: Scalar,
        dv: Scalar,
    ) -> KernelResult<Vec<ScanFile>> {
        let input_schema = schema_ref! {
            nullable "path": STRING,
            nullable "size": LONG,
            nullable "filemod": LONG,
            nullable "dv": (DeletionVectorDescriptor::to_schema()),
        };
        let input = values_to_record_batch(Values::new(
            input_schema,
            vec![vec![path, size, last_modified, dv]],
        ))
        .unwrap();
        let dynamic_scan = DynamicScan {
            schema: schema_ref! {},
            file_type: FileType::Parquet,
            base_url: Url::parse("memory:///").unwrap(),
            file_constant_columns: vec![],
            path_column: column_name!("path"),
            file_size_column: column_name!("size"),
            last_modified_column: column_name!("filemod"),
            dv_column: Some(column_name!("dv")),
        };

        dynamic_scan_files(&dynamic_scan, &[input])
    }

    #[test]
    fn dynamic_scan_executor_rejects_non_null_deletion_vector() {
        let err = dynamic_scan_files_result(
            "file.parquet".into(),
            1_i64.into(),
            0_i64.into(),
            present_dv(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("with deletion vectors"), "{err}");
    }

    #[rstest]
    #[case::path(
        Scalar::Null(DataType::STRING),
        1_i64.into(),
        0_i64.into(),
        "path must not be null"
    )]
    #[case::size(
        "file.parquet".into(),
        Scalar::Null(DataType::LONG),
        0_i64.into(),
        "file size must not be null"
    )]
    #[case::last_modified(
        "file.parquet".into(),
        1_i64.into(),
        Scalar::Null(DataType::LONG),
        "last-modified time must not be null"
    )]
    fn dynamic_scan_executor_rejects_null_required_field(
        #[case] path: Scalar,
        #[case] size: Scalar,
        #[case] last_modified: Scalar,
        #[case] needle: &str,
    ) {
        let err = dynamic_scan_files_result(path, size, last_modified, null_dv()).unwrap_err();
        assert!(err.to_string().contains(needle), "{err}");
    }

    #[rstest]
    #[case::zero(0_i64.into(), "file size must be positive")]
    #[case::negative((-1_i64).into(), "file size must be positive")]
    fn dynamic_scan_executor_rejects_invalid_size(#[case] size: Scalar, #[case] needle: &str) {
        let err = dynamic_scan_files_result("file.parquet".into(), size, 0_i64.into(), null_dv())
            .unwrap_err();
        assert!(err.to_string().contains(needle), "{err}");
    }

    #[test]
    fn dynamic_scan_executor_accepts_i64_max_file_size() {
        let err = dynamic_scan_files_result(
            "file.parquet".into(),
            i64::MAX.into(),
            Scalar::Null(DataType::LONG),
            null_dv(),
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("last-modified time must not be null"),
            "got a size validation error before last-modified validation: {err}"
        );
    }

    #[test]
    fn dynamic_scan_threads_last_modified_into_file_meta() {
        let files = dynamic_scan_files_result(
            "file.parquet".into(),
            1_i64.into(),
            1_700_000_000_123_i64.into(),
            null_dv(),
        )
        .unwrap();

        assert_eq!(files[0].meta.last_modified, 1_700_000_000_123);
    }

    #[test]
    fn dynamic_scan_executor_accepts_no_dv_column() {
        let input_schema = schema_ref! {
            nullable "path": STRING,
            nullable "size": LONG,
            nullable "filemod": LONG,
        };
        let input = values_to_record_batch(Values::new(
            input_schema,
            vec![vec!["file.parquet".into(), 1_i64.into(), 42_i64.into()]],
        ))
        .unwrap();
        let dynamic_scan = DynamicScan {
            schema: schema_ref! {},
            file_type: FileType::Parquet,
            base_url: Url::parse("memory:///").unwrap(),
            file_constant_columns: vec![],
            path_column: column_name!("path"),
            file_size_column: column_name!("size"),
            last_modified_column: column_name!("filemod"),
            dv_column: None,
        };
        let files = dynamic_scan_files(&dynamic_scan, &[input]).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].meta.last_modified, 42);
    }

    #[test]
    fn dynamic_scan_treats_dv_under_null_ancestor_as_null() {
        let metadata_type = schema! {
            nullable "dv": (DeletionVectorDescriptor::to_schema()),
        };
        let input_schema = schema_ref! {
            not_null "path": STRING,
            not_null "size": LONG,
            not_null "filemod": LONG,
            nullable "metadata": (metadata_type.clone()),
        };
        let metadata_schema: ArrowSchema = (&metadata_type).try_into_arrow().unwrap();
        let metadata = StructArray::new(
            metadata_schema.fields().clone(),
            vec![present_dv().to_array(1).unwrap()],
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        let arrow_schema = Arc::new(input_schema.as_ref().try_into_arrow().unwrap());
        let input = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(StringArray::from(vec!["file.parquet"])),
                Arc::new(Int64Array::from(vec![1_i64])),
                Arc::new(Int64Array::from(vec![0_i64])),
                Arc::new(metadata),
            ],
        )
        .unwrap();
        let dynamic_scan = DynamicScan {
            schema: schema_ref! {},
            file_type: FileType::Parquet,
            base_url: Url::parse("memory:///").unwrap(),
            file_constant_columns: vec![],
            path_column: column_name!("path"),
            file_size_column: column_name!("size"),
            last_modified_column: column_name!("filemod"),
            dv_column: Some(column_name!("metadata.dv")),
        };

        assert_eq!(
            dynamic_scan_files(&dynamic_scan, &[input]).unwrap().len(),
            1
        );
    }
}
