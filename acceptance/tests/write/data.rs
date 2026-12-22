//! Stage logical DAT rows and file removals through the selected transaction mode.

use std::collections::HashSet;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datatest_stable::Result;
use delta_kernel::SnapshotRef;
use delta_kernel::arrow::array::{AsArray, BooleanArray, RecordBatch, UInt32Array, new_null_array};
use delta_kernel::arrow::compute::kernels::zip::zip;
use delta_kernel::arrow::compute::{
    CastOptions, cast_with_options, filter_record_batch, take_record_batch,
};
use delta_kernel::arrow::datatypes::{DataType, Schema as ArrowSchema, TimeUnit};
use delta_kernel::arrow::row::{RowConverter, SortField};
use delta_kernel::engine::arrow_conversion::TryFromKernel;
use delta_kernel::engine::arrow_conversion::scalar::extract_primitive_scalar;
use delta_kernel::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use delta_kernel::engine::arrow_expression::evaluate_expression::{
    evaluate_expression, evaluate_predicate,
};
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use delta_kernel::parquet::basic::Type as PhysicalType;
use delta_kernel::parquet::errors::Result as ParquetResult;
use delta_kernel::schema::StructType;
use delta_kernel::transaction::{Transaction, UpdateTable};
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use delta_kernel_workloads::predicate_parser::{parse_assignment, parse_predicate};
use itertools::Itertools;
use test_utils::{TransactionTestHelper, read_actions_from_commit, read_scan};

use super::{Operation, RemoveFile};

// Keep the staging state alive until the same transaction commits. Declarative relations
// reference the data retained in this state.
pub(super) struct Staging<'a, M: TransactionTestHelper> {
    pub helper: &'a M,
    pub state: M::State,
    pub txn: Transaction<UpdateTable, M>,
    pub engine: &'a Arc<DefaultEngine<TokioBackgroundExecutor>>,
}

impl<M: TransactionTestHelper> Staging<'_, M> {
    pub(super) async fn insert<'a>(
        &mut self,
        dir: &Path,
        inputs: impl Iterator<Item = &'a str>,
        schema: &StructType,
    ) -> Result<()> {
        let schema = Arc::new(ArrowSchema::try_from_kernel(schema)?);
        for file in inputs {
            let path = dir.join(file).canonicalize()?;
            if !path.starts_with(dir.join("data").canonicalize()?) {
                return Err(format!("input outside workload data directory: {file}").into());
            }
            for batch in open_parquet(File::open(path)?)?.build()? {
                let batch = align_input(batch?, schema.clone())?;
                self.stage_batch(batch).await?;
            }
        }
        Ok(())
    }

    pub(super) fn remove(
        &mut self,
        snapshot: &SnapshotRef,
        remove_files: &[RemoveFile],
    ) -> Result<()> {
        // DAT names files by the commit that added them. Resolve those ordinals against the
        // local log because each writer chooses its own file names and partition layout.
        let mut paths = HashSet::new();
        for source in remove_files {
            let adds =
                read_actions_from_commit(snapshot.table_root(), source.added_at_commit, "add")?;
            assert!(!adds.is_empty());
            paths.extend(
                adds.into_iter()
                    .map(|add| add["path"].as_str().unwrap().to_owned()),
            );
        }
        let scan = snapshot.clone().scan_builder().build()?;
        for metadata in scan.scan_metadata(self.engine.as_ref())? {
            let files = metadata?.scan_files.apply_selection_vector()?;
            let batch = files.try_into_record_batch()?;
            let selected = batch
                .column_by_name("path")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .map(|p| paths.remove(p.unwrap()))
                .collect_vec();
            if selected.contains(&true) {
                let filtered =
                    FilteredEngineData::try_new(Box::new(ArrowEngineData::new(batch)), selected)?;
                self.helper
                    .stage_file_removals(&mut self.txn, filtered, &self.state)?;
            }
        }
        assert!(paths.is_empty(), "missing active files {paths:?}");
        Ok(())
    }

    pub(super) async fn rewrite(&mut self, snapshot: &SnapshotRef, op: &Operation) -> Result<()> {
        let (predicate, assignments) = match op {
            Operation::Delete { predicate } => (predicate, None),
            Operation::Update { predicate, set } if !set.is_empty() => (predicate, Some(set)),
            _ => return Err("expected delete or non-empty update".into()),
        };
        let schema = snapshot.schema();
        let predicate = Arc::new(parse_predicate(predicate, &schema)?);
        let mut updates = Vec::new();
        for (name, sql) in assignments.into_iter().flatten() {
            let field = schema.field(name).ok_or("missing update column")?;
            let expr = parse_assignment(sql, &schema, field.data_type())?;
            updates.push((field, expr));
        }
        // The scan predicate prunes whole files. Rewrite all rows in the candidate files,
        // preserving rows where the SQL predicate is false or null.
        let scan = snapshot
            .clone()
            .scan_builder()
            .with_predicate(predicate.clone())
            .build()?;
        for metadata in scan.scan_metadata(self.engine.as_ref())? {
            self.helper
                .stage_file_removals(&mut self.txn, metadata?.scan_files, &self.state)?;
        }
        for batch in read_scan(&scan, self.engine.clone())? {
            let mask = evaluate_predicate(&predicate, &batch, false /* inverted */)?;
            let result = if updates.is_empty() {
                let keep = BooleanArray::from(mask.iter().map(|v| v != Some(true)).collect_vec());
                filter_record_batch(&batch, &keep)?
            } else {
                let mut columns = batch.columns().to_vec();
                for (field, expr) in &updates {
                    let values = evaluate_expression(expr, &batch, Some(field.data_type()))?;
                    let index = batch.schema().index_of(field.name())?;
                    columns[index] = zip(&mask, &values, batch.column(index))?;
                }
                RecordBatch::try_new(batch.schema(), columns)?
            };
            if result.num_rows() > 0 {
                self.stage_batch(result).await?;
            }
        }
        Ok(())
    }

    async fn stage_batch(&mut self, batch: RecordBatch) -> Result<()> {
        let write = self.txn.write_state()?;
        let names = self.txn.logical_partition_columns().to_vec();
        if names.is_empty() {
            let context = write.write_context_builder().build()?;
            let adds = self
                .engine
                .write_parquet(&ArrowEngineData::new(batch), &context)
                .await?;
            self.helper
                .stage_file_additions(&mut self.txn, adds, &self.state)?;
            return Ok(());
        }

        // DAT supplies logical rows including partition columns. The writer takes one partition
        // at a time, with typed partition values supplied separately from the data columns.
        let columns = names
            .iter()
            .map(|name| batch.column_by_name(name).unwrap().clone())
            .collect_vec();
        let fields = columns
            .iter()
            .map(|c| SortField::new(c.data_type().clone()))
            .collect();
        let rows = RowConverter::new(fields)?.convert_columns(&columns)?;
        let groups = rows
            .iter()
            .enumerate()
            .map(|(i, key)| (key, i as u32))
            .into_group_map();
        let indices = batch
            .schema()
            .fields()
            .iter()
            .positions(|field| !names.contains(field.name()))
            .collect_vec();
        let data = batch.project(&indices)?;
        for group in groups.into_values() {
            let values = names
                .iter()
                .zip(&columns)
                .map(|(name, array)| {
                    extract_primitive_scalar(array.as_ref(), group[0] as usize)
                        .map(|value| (name.clone(), value))
                })
                .try_collect()?;
            let context = write
                .write_context_builder()
                .with_partition_values(values)
                .build()?;
            let selected = take_record_batch(&data, &UInt32Array::from(group))?;
            let adds = self
                .engine
                .write_parquet(&ArrowEngineData::new(selected), &context)
                .await?;
            self.helper
                .stage_file_additions(&mut self.txn, adds, &self.state)?;
        }
        Ok(())
    }
}

fn align_input(batch: RecordBatch, schema: Arc<ArrowSchema>) -> Result<RecordBatch> {
    for field in batch.schema().fields() {
        schema.index_of(field.name())?;
    }
    let columns = schema
        .fields()
        .iter()
        .map(|field| match batch.column_by_name(field.name()) {
            Some(array) => cast_with_options(
                array,
                field.data_type(),
                &CastOptions {
                    safe: false,
                    ..Default::default()
                },
            ),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        })
        .try_collect()?;
    Ok(RecordBatch::try_new(schema, columns)?)
}

// DAT's Spark INT96 files can contain years outside the nanosecond timestamp range.
// Request microseconds from the decoder before Arrow has a chance to overflow.
pub(super) fn open_parquet(file: File) -> ParquetResult<ParquetRecordBatchReaderBuilder<File>> {
    let mut metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())?;
    let columns = metadata.parquet_schema().columns();
    if columns
        .iter()
        .any(|col| col.physical_type() == PhysicalType::INT96)
    {
        let fields = metadata
            .schema()
            .fields()
            .iter()
            .map(|f| {
                if columns.iter().any(|c| {
                    c.physical_type() == PhysicalType::INT96
                        && c.path().parts() == std::slice::from_ref(f.name())
                }) {
                    return f.as_ref().clone().with_data_type(DataType::Timestamp(
                        TimeUnit::Microsecond,
                        Some("UTC".into()),
                    ));
                }
                f.as_ref().clone()
            })
            .collect_vec();
        let options = ArrowReaderOptions::new().with_schema(Arc::new(ArrowSchema::new(fields)));
        metadata = ArrowReaderMetadata::try_new(metadata.metadata().clone(), options)?;
    }
    Ok(ParquetRecordBatchReaderBuilder::new_with_metadata(
        file, metadata,
    ))
}
