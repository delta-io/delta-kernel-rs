//! A [`ParquetHandler`] implementation backed by a [`PlanExecutor`].

use std::sync::Arc;

use tracing::trace;
use url::Url;

use crate::plans::{IoOperation, Operation, PlanBuilder, PlanExecutor};
use crate::schema::SchemaRef;
use crate::{
    EngineData, FileDataReadResultIterator, FileMeta, FileSize, KernelError, KernelResult,
    KernelResultIterator, ParquetFooter, ParquetHandler, ParquetReadOptions, PredicateRef,
};

/// A [`ParquetHandler`] that delegates to a [`PlanExecutor`].
///
/// Plain reads use the executor even when a cancellation token is supplied. Cancellation is
/// checked before execution and between batches. It cannot interrupt an in-flight executor call.
/// Operations the executor does not support delegate to `fallback` when configured, and otherwise
/// return an unsupported error.
pub struct PlanBasedParquetHandler {
    executor: Arc<dyn PlanExecutor>,
    fallback: Option<Arc<dyn ParquetHandler>>,
}

impl PlanBasedParquetHandler {
    /// Construct a handler that delegates not-yet-implemented operations to `fallback`, or returns
    /// an unsupported error for them when `fallback` is `None`.
    pub fn new(
        plan_executor: Arc<dyn PlanExecutor>,
        fallback: Option<Arc<dyn ParquetHandler>>,
    ) -> Self {
        Self {
            executor: plan_executor,
            fallback,
        }
    }
}

impl ParquetHandler for PlanBasedParquetHandler {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        _predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        // TODO: `_predicate` is dropped. Re-apply it as a Filter node over the scan; the
        // single-node executor can then match the filter -> scan shape.
        let query = PlanBuilder::scan_parquet(files.to_vec(), &[], physical_schema)?.build()?;
        self.executor
            .execute_op(Operation::QueryPlan(query))?
            .into_data()
    }

    fn read_parquet_file_with_options(
        &self,
        file: &FileMeta,
        read_schema: SchemaRef,
        options: ParquetReadOptions,
    ) -> KernelResult<FileDataReadResultIterator> {
        if let Some(fallback) = &self.fallback
            && !options.is_plain()
        {
            return fallback.read_parquet_file_with_options(file, read_schema, options);
        }
        options.read_with_legacy_handler(self, file, read_schema)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        let Some(fallback) = &self.fallback else {
            return Err(KernelError::unsupported(
                "PlanBasedParquetHandler does not support write_parquet_file yet, and no fallback \
                 handler is configured",
            ));
        };
        trace!(%location, "PlanBasedParquetHandler delegating write_parquet_file to fallback handler");
        fallback.write_parquet_file(location, data)
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        let op = IoOperation::parquet_footer(file.clone());
        self.executor
            .execute_op(Operation::IoOperation(op))?
            .into_parquet_footer()
    }
}

#[cfg(test)]
mod tests {
    // TODO(#2618): Refactor and share a test suite with sync engine tests.

    use std::path::Path;
    use std::sync::Arc;

    use rstest::rstest;
    use tempfile::tempdir;
    use test_utils::get_column;
    use url::Url;

    use super::PlanBasedParquetHandler;
    use crate::arrow::array::{Array, Int64Array, RecordBatch};
    use crate::engine::CountingEngine;
    use crate::engine::arrow_conversion::TryIntoKernel as _;
    use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::expressions::{col, lit};
    use crate::parquet::arrow::arrow_writer::ArrowWriter;
    use crate::schema::{SchemaRef, schema_ref};
    use crate::unit_test_utils::TestCancellationToken;
    use crate::{
        Engine as _, EngineData, FileMeta, KernelError, ParquetHandler as _, ParquetReadOptions,
    };

    fn make_handler() -> PlanBasedParquetHandler {
        PlanBasedParquetHandler::new(
            Arc::new(SyncPlanExecutor::default()),
            Some(SyncEngine::new().parquet_handler()),
        )
    }

    fn single_column_batch() -> RecordBatch {
        RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as Arc<dyn Array>,
        )])
        .unwrap()
    }

    #[rstest]
    fn exact_read_requires_fallback_only_for_advanced_options(
        #[values(false, true)] with_fallback: bool,
        #[values(false, true)] filtered: bool,
        #[values(false, true)] with_token: bool,
    ) {
        // GIVEN: The executor supports plain reads. Only the fallback can filter rows.
        let dir = tempdir().unwrap();
        let (file, schema) =
            make_test_parquet_file(&dir.path().join("data.parquet"), &single_column_batch());
        let fallback = CountingEngine::new(Arc::new(SyncEngine::new()));
        let handler = PlanBasedParquetHandler::new(
            Arc::new(SyncPlanExecutor::default()),
            with_fallback.then(|| fallback.parquet_handler()),
        );
        let mut options = ParquetReadOptions::default();
        if with_token {
            options = options.with_cancellation_token(Arc::new(TestCancellationToken::default()));
        }
        if filtered {
            options = options
                .with_row_filter(Arc::new(col!("value").gt(lit(1i64))))
                .with_result_offset(1)
                .with_result_limit(1);
        }

        // WHEN: Read all rows or skip the first matching row.
        let result = handler.read_parquet_file_with_options(&file, schema, options);

        // THEN: Only filtered reads use the fallback, regardless of the cancellation token.
        assert_eq!(
            fallback.parquet.op_count(),
            u64::from(filtered && with_fallback)
        );
        if filtered && !with_fallback {
            let error = result.err().unwrap();
            assert!(matches!(
                error.without_backtrace(),
                KernelError::Unsupported(_)
            ));
            return;
        }
        let values: Vec<_> = result
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.try_into_record_batch().unwrap();
                get_column!(batch, "value", Int64Array).values().to_vec()
            })
            .collect();
        assert_eq!(values, if filtered { vec![3] } else { vec![1, 2, 3] });
    }

    #[test]
    fn test_write_parquet_file_delegates_to_fallback() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("out.parquet");
        let url = Url::from_file_path(&path).unwrap();
        let data: Box<dyn EngineData> = Box::new(ArrowEngineData::new(single_column_batch()));
        make_handler()
            .write_parquet_file(url.clone(), Box::new(std::iter::once(Ok(data))))
            .unwrap();

        // Read it back to confirm the fallback actually wrote the rows.
        let schema = schema_ref! { nullable "value": LONG };
        let file_meta = FileMeta {
            location: url,
            last_modified: 0,
            size: std::fs::metadata(&path).unwrap().len(),
        };
        let rows: usize = make_handler()
            .read_parquet_files(&[file_meta], schema, None)
            .unwrap()
            .map(|batch| batch.unwrap().len())
            .sum();
        assert_eq!(rows, 3);
    }

    fn file_meta_for(path: &Path) -> FileMeta {
        let url = Url::from_file_path(path).unwrap();
        let size = std::fs::metadata(path).unwrap().len();
        FileMeta {
            location: url,
            last_modified: 0,
            size,
        }
    }

    fn make_test_parquet_file(path: &Path, batch: &RecordBatch) -> (FileMeta, SchemaRef) {
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();

        let file_meta = file_meta_for(path);
        let schema = Arc::new(batch.schema().as_ref().try_into_kernel().unwrap());
        (file_meta, schema)
    }

    #[test]
    fn test_read_parquet_files() {
        let temp_dir = tempdir().unwrap();
        let file_path = temp_dir.path().join("data.parquet");
        let batch = RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(Int64Array::from(vec![10, 20, 30])) as Arc<dyn Array>,
        )])
        .unwrap();
        let (file_meta, schema) = make_test_parquet_file(&file_path, &batch);

        let batches: Vec<RecordBatch> = make_handler()
            .read_parquet_files(&[file_meta], schema, None)
            .unwrap()
            .map(|r| {
                ArrowEngineData::try_from_engine_data(r.unwrap())
                    .unwrap()
                    .into()
            })
            .collect();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[10, 20, 30]
        );
    }

    /// No files -> an absent plan -> a zero-row result (no rows, no error).
    #[test]
    fn test_read_parquet_files_empty_is_empty() {
        let schema = schema_ref! { nullable "value": LONG };
        let rows: usize = make_handler()
            .read_parquet_files(&[], schema, None)
            .unwrap()
            .map(|batch| batch.unwrap().len())
            .sum();
        assert_eq!(rows, 0);
    }

    // TODO(#2618): Restore once `PlanBasedParquetHandler` moves to delta_kernel_default_engine
    // and can use the test_utils::engine_contract helpers without the kernel-cfg-test cycle issue.
    //
    // #[test]
    // fn test_parquet_handler_reads_contract() {
    //     test_parquet_handler_reads_file_with_arrow_schema(&make_handler());
    // }
    //
    // #[test]
    // fn test_read_parquet_footer_contract() {
    //     test_parquet_handler_reads_footer(&make_handler());
    // }
    //
    // #[test]
    // fn test_read_parquet_footer_missing_file_contract() {
    //     test_parquet_handler_footer_errors_on_missing_file(&make_handler());
    // }
    //
    // #[test]
    // fn test_read_parquet_footer_preserves_field_ids_contract() {
    //     test_parquet_handler_footer_preserves_field_ids(&make_handler());
    // }
}
