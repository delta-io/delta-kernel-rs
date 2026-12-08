//! A [`JsonHandler`] implementation backed by a [`PlanExecutor`].

use std::sync::Arc;

use tracing::trace;
use url::Url;

#[cfg(not(feature = "arrow-engine"))]
use crate::KernelError;
#[cfg(feature = "arrow-engine")]
use crate::engine::arrow_utils;
use crate::plans::{Operation, PlanBuilder, PlanExecutor, PlanExecutorCapabilities};
use crate::schema::SchemaRef;
use crate::{
    EngineData, FileDataReadResultIterator, FileMeta, FileSize, FilteredEngineData, JsonHandler,
    KernelResult, KernelResultIterator, PredicateRef,
};

/// A [`JsonHandler`] that delegates to a [`PlanExecutor`].
///
/// Reads use executor plans. With Arrow enabled, the handler also parses JSON and can write
/// encoded bytes through the executor. A configured fallback takes precedence for writes.
pub struct PlanBasedJsonHandler {
    executor: Arc<dyn PlanExecutor>,
    fallback: Option<Arc<dyn JsonHandler>>,
}

impl PlanBasedJsonHandler {
    /// Creates a handler with optional fallback support for writing and non-Arrow parsing.
    pub fn new(
        plan_executor: Arc<dyn PlanExecutor>,
        fallback: Option<Arc<dyn JsonHandler>>,
    ) -> Self {
        Self {
            executor: plan_executor,
            fallback,
        }
    }
}

impl JsonHandler for PlanBasedJsonHandler {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        #[cfg(feature = "arrow-engine")]
        {
            arrow_utils::parse_json(json_strings, output_schema)
        }
        #[cfg(not(feature = "arrow-engine"))]
        {
            self.fallback
                .as_ref()
                .ok_or_else(|| {
                    KernelError::unsupported("JSON parsing requires a fallback handler")
                })?
                .parse_json(json_strings, output_schema)
        }
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let mut query = PlanBuilder::scan_json(files.to_vec(), &[], physical_schema)?;
        if let Some(predicate) = predicate
            && self.executor.capabilities() == PlanExecutorCapabilities::Full
        {
            query = query.filter(predicate)?;
        }
        self.executor
            .execute_op(Operation::QueryPlan(query.build()?))?
            .into_data()
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize> {
        if let Some(fallback) = &self.fallback {
            trace!(%path, "PlanBasedJsonHandler delegating write_json_file to fallback handler");
            return fallback.write_json_file(path, data, overwrite);
        }
        #[cfg(feature = "arrow-engine")]
        {
            let bytes = arrow_utils::to_json_bytes(data)?;
            let size = bytes.len() as FileSize;
            let write =
                crate::plans::IoOperation::write_bytes(path.clone(), bytes.into(), overwrite);
            self.executor
                .execute_op(Operation::IoOperation(write))?
                .into_unit()?;
            Ok(size)
        }
        #[cfg(not(feature = "arrow-engine"))]
        Err(KernelError::unsupported(
            "PlanBasedJsonHandler does not support write_json_file yet, and no fallback \
             handler is configured",
        ))
    }
}

#[cfg(test)]
mod tests {
    // TODO(#2618): Refactor and share a test suite with sync engine tests.

    use std::io::Write as _;
    use std::sync::Arc;

    use rstest::rstest;
    use tempfile::{NamedTempFile, tempdir};
    use url::Url;

    use super::PlanBasedJsonHandler;
    use crate::arrow::array::{Array, Int32Array, RecordBatch, StringArray};
    use crate::engine::arrow_data::ArrowEngineData;
    use crate::engine::plans::parquet::PlanBasedParquetHandler;
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::engine_data::FilteredEngineData;
    use crate::schema::{SchemaRef, schema_ref};
    use crate::{
        Engine as _, EngineData, FileDataReadResultIterator, FileMeta, JsonHandler as _,
        KernelResult, ParquetHandler as _,
    };

    fn make_handler() -> PlanBasedJsonHandler {
        PlanBasedJsonHandler::new(
            Arc::new(SyncPlanExecutor::default()),
            Some(SyncEngine::new().json_handler()),
        )
    }

    fn single_column_data(values: Vec<&str>) -> Box<dyn EngineData> {
        let batch = RecordBatch::try_from_iter(vec![(
            "x",
            Arc::new(StringArray::from(values)) as Arc<dyn Array>,
        )])
        .unwrap();
        Box::new(ArrowEngineData::new(batch))
    }

    #[test]
    fn test_write_json_file_delegates_to_fallback() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("out.json");
        let url = Url::from_file_path(&path).unwrap();
        let filtered = Ok(FilteredEngineData::with_all_rows_selected(
            single_column_data(vec!["a", "b"]),
        ));
        let written_size = make_handler()
            .write_json_file(&url, Box::new(std::iter::once(filtered)), false)
            .unwrap();
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(written_size, contents.len() as u64);
        assert_eq!(contents, "{\"x\":\"a\"}\n{\"x\":\"b\"}\n");
    }

    #[test]
    fn writes_json_through_executor_without_fallback() {
        let directory = tempdir().unwrap();
        let file = directory.path().join("commit.json");
        let url = Url::from_file_path(&file).unwrap();
        let handler = PlanBasedJsonHandler::new(Arc::new(SyncPlanExecutor::default()), None);
        let write = |value, overwrite| {
            let batch = FilteredEngineData::with_all_rows_selected(single_column_data(vec![value]));
            handler.write_json_file(&url, Box::new(std::iter::once(Ok(batch))), overwrite)
        };
        assert_eq!(write("first", false).unwrap(), 14);
        assert!(write("other", false).is_err());
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            "{\"x\":\"first\"}\n"
        );
        assert_eq!(write("second", true).unwrap(), 15);
        assert_eq!(
            std::fs::read_to_string(file).unwrap(),
            "{\"x\":\"second\"}\n"
        );
    }

    #[test]
    fn log_json_omits_struct_nulls_but_retains_map_nulls_and_selection() {
        use crate::EvaluationHandler as _;
        use crate::engine::arrow_expression::ArrowEvaluationHandler;
        use crate::expressions::{MapData, Scalar};
        use crate::schema::{DataType, MapType, StructField, StructType};

        let schema = Arc::new(
            StructType::try_new([
                StructField::nullable(
                    "tags",
                    DataType::from(MapType::new(DataType::STRING, DataType::STRING, true)),
                ),
                StructField::nullable("absent", DataType::STRING),
            ])
            .unwrap(),
        );
        let row = vec![
            Scalar::Map(
                MapData::try_new(
                    MapType::new(DataType::STRING, DataType::STRING, true),
                    [(Scalar::String("nil".into()), Scalar::Null(DataType::STRING))],
                )
                .unwrap(),
            ),
            Scalar::Null(DataType::STRING),
        ];
        let data = ArrowEvaluationHandler
            .create_many(schema, vec![row.clone(), row])
            .unwrap();
        let selected = FilteredEngineData::try_new(data, vec![false, true]).unwrap();
        let dir = tempdir().unwrap();
        let file = dir.path().join("commit.json");
        let url = Url::from_file_path(&file).unwrap();
        let handler = PlanBasedJsonHandler::new(Arc::new(SyncPlanExecutor::default()), None);
        handler
            .write_json_file(&url, Box::new(std::iter::once(Ok(selected))), false)
            .unwrap();
        let bytes = std::fs::read(file).unwrap();
        assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 1);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({"tags": {"nil": null}})
        );
    }

    fn make_parquet_handler() -> PlanBasedParquetHandler {
        PlanBasedParquetHandler::new(
            Arc::new(SyncPlanExecutor::default()),
            Some(SyncEngine::new().parquet_handler()),
        )
    }

    fn temp_json_file(lines: &[&str]) -> (NamedTempFile, FileMeta) {
        let mut temp_file = NamedTempFile::new().unwrap();
        for line in lines {
            writeln!(temp_file, "{line}").unwrap();
        }
        let path = temp_file.path();
        let file_url = Url::from_file_path(path).unwrap();
        let size = std::fs::metadata(path).unwrap().len();
        let file_meta = FileMeta {
            location: file_url,
            last_modified: 0,
            size,
        };
        (temp_file, file_meta)
    }

    #[test]
    fn test_read_json_files() {
        let (_temp, file_meta) = temp_json_file(&[r#"{"x": 1}"#, r#"{"x": 2}"#, r#"{"x": 3}"#]);
        let schema = schema_ref! { not_null "x": INTEGER };

        let mut iter = make_handler()
            .read_json_files(&[file_meta], schema, None)
            .unwrap();

        let batch = iter.next().expect("expected at least one batch").unwrap();
        let record_batch: RecordBatch =
            ArrowEngineData::try_from_engine_data(batch).unwrap().into();
        assert_eq!(record_batch.num_rows(), 3);
        assert_eq!(record_batch.num_columns(), 1);
        assert_eq!(
            record_batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[1, 2, 3]
        );
        assert!(iter.next().is_none(), "expected exactly one batch");
    }

    fn test_schema() -> SchemaRef {
        schema_ref! { not_null "x": INTEGER }
    }

    /// No files -> an absent plan -> a zero-row result (no rows, no error), for either handler.
    #[rstest]
    #[case(make_handler().read_json_files(&[], test_schema(), None))]
    #[case(make_parquet_handler().read_parquet_files(&[], test_schema(), None))]
    fn empty_input_yields_no_rows(#[case] res: KernelResult<FileDataReadResultIterator>) {
        let rows: usize = res.unwrap().map(|batch| batch.unwrap().len()).sum();
        assert_eq!(rows, 0);
    }

    #[test]
    fn test_parse_json() {
        let json_strings = StringArray::from(vec![r#"{"x": 1}"#, r#"{"x": 2}"#, r#"{"x": 3}"#]);
        let input_batch = RecordBatch::try_from_iter(vec![(
            "json",
            Arc::new(json_strings) as Arc<dyn crate::arrow::array::Array>,
        )])
        .unwrap();
        let input: Box<dyn EngineData> = Box::new(ArrowEngineData::new(input_batch));

        let output_schema = schema_ref! { not_null "x": INTEGER };

        let parsed = make_handler().parse_json(input, output_schema).unwrap();
        let record_batch: RecordBatch = ArrowEngineData::try_from_engine_data(parsed)
            .unwrap()
            .into();
        assert_eq!(record_batch.num_rows(), 3);
        assert_eq!(record_batch.num_columns(), 1);
        assert_eq!(
            record_batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[1, 2, 3]
        );
    }

    // TODO(#2618): Restore once `PlanBasedJsonHandler` moves to delta_kernel_default_engine and
    // can use the test_utils::engine_contract helpers without the kernel-cfg-test cycle issue.
    //
    // #[test]
    // fn test_file_path_contract() {
    //     test_json_handler_file_path_contract(&make_handler());
    // }
}
