use std::sync::{Arc, Mutex};

use rstest::rstest;
use tempfile::TempDir;
use url::Url;

use super::ArrowFilePlanExecutor;
use crate::arrow::array::{Array as _, ArrayRef, Int64Array, RecordBatch, StringArray};
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::plans::PlanBasedEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::parquet::arrow::ArrowWriter;
use crate::parquet::basic::Compression;
use crate::parquet::file::properties::WriterProperties;
use crate::plans::ir::nodes::ScanFile;
use crate::plans::{
    IoOperation, Operation, PlanBuilder, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use crate::schema::{DataType, MetadataColumnSpec, StructField, StructType, schema_ref};
use crate::unit_test_utils::load_test_table;
use crate::{Engine as _, FileMeta, KernelError, KernelResult, Snapshot};

struct RecordingIo {
    reads: Mutex<Vec<Url>>,
}

impl RecordingIo {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            reads: Mutex::default(),
        })
    }
}

impl PlanExecutor for RecordingIo {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match &operation {
            Operation::QueryPlan(_) => panic!("query reached the I/O delegate"),
            Operation::IoOperation(IoOperation::ParquetFooter { .. }) => {
                panic!("footer reached the I/O delegate")
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                self.reads
                    .lock()
                    .unwrap()
                    .extend(files.iter().map(|(url, _)| url.clone()));
            }
            _ => {}
        }
        SyncPlanExecutor::default().execute_op(operation)
    }
}

fn file(directory: &TempDir, name: &str, bytes: &[u8]) -> FileMeta {
    let path = directory.path().join(name);
    std::fs::write(&path, bytes).unwrap();
    FileMeta {
        location: Url::from_file_path(path).unwrap(),
        last_modified: 0,
        size: bytes.len() as u64,
    }
}

fn batches(result: PlanResult) -> Vec<RecordBatch> {
    result
        .into_data()
        .unwrap()
        .map(|b| b.unwrap().try_into_record_batch().unwrap())
        .collect()
}

#[test]
fn json_scan_is_lazy_and_keeps_file_row_order_and_constants() {
    let directory = TempDir::new().unwrap();
    let first = file(
        &directory,
        "first.json",
        b"{\"value\":\"first\"}\n{\"value\":null}\n",
    );
    let second = file(&directory, "second.json", b"{\"value\":\"second\"}\n");
    let schema = Arc::new(
        StructType::try_new([
            StructField::nullable("value", DataType::STRING),
            StructField::not_null("version", DataType::LONG),
            StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath),
        ])
        .unwrap(),
    );
    let files = vec![
        ScanFile {
            meta: first.clone(),
            file_constants: vec![10_i64.into()],
        },
        ScanFile {
            meta: second.clone(),
            file_constants: vec![20_i64.into()],
        },
    ];
    let plan = PlanBuilder::scan_json(files, &["version"], schema)
        .unwrap()
        .build()
        .unwrap();
    let io = RecordingIo::new();
    let executor = ArrowFilePlanExecutor::new(io.clone());
    assert_eq!(executor.capabilities(), PlanExecutorCapabilities::IoOnly);
    let mut data = executor
        .execute_op(Operation::QueryPlan(plan))
        .unwrap()
        .into_data()
        .unwrap();
    assert!(io.reads.lock().unwrap().is_empty());
    let first_batch = data
        .next()
        .unwrap()
        .unwrap()
        .try_into_record_batch()
        .unwrap();
    assert_eq!(*io.reads.lock().unwrap(), vec![first.location.clone()]);
    let values = first_batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(values.value(0), "first");
    assert!(values.is_null(1));
    let versions = first_batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(versions.values(), &[10, 10]);
    let paths = first_batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(paths.value(0), first.location.as_str());
    assert_eq!(paths.value(1), first.location.as_str());
    let second_batch = data
        .next()
        .unwrap()
        .unwrap()
        .try_into_record_batch()
        .unwrap();
    let values = second_batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(values.value(0), "second");
    assert_eq!(
        *io.reads.lock().unwrap(),
        vec![first.location, second.location]
    );
    assert!(data.next().is_none());
}

#[test]
fn missing_file_error_is_deferred_until_that_file_is_consumed() {
    let directory = TempDir::new().unwrap();
    let first = file(&directory, "first.json", b"{\"value\":1}\n");
    let mut missing = first.clone();
    missing.location = Url::from_file_path(directory.path().join("missing.json")).unwrap();
    let schema = schema_ref! { nullable "value": LONG };
    let plan = PlanBuilder::scan_json(vec![first.clone(), missing.clone()], &[], schema)
        .unwrap()
        .build()
        .unwrap();
    let io = RecordingIo::new();
    let mut data = ArrowFilePlanExecutor::new(io.clone())
        .execute_op(Operation::QueryPlan(plan))
        .unwrap()
        .into_data()
        .unwrap();
    assert!(io.reads.lock().unwrap().is_empty());
    assert_eq!(data.next().unwrap().unwrap().len(), 1);
    assert_eq!(*io.reads.lock().unwrap(), vec![first.location]);
    let error = data.next().unwrap().err().unwrap();
    assert!(matches!(
        error.without_backtrace(),
        KernelError::FileNotFound(_)
    ));
    assert_eq!(io.reads.lock().unwrap().len(), 2);
}

#[rstest]
#[case(b"{broken".as_slice())]
#[case(b"{\"value\":\"\xff\"}".as_slice())]
fn invalid_json_returns_an_error_without_host_query(#[case] bytes: &[u8]) {
    let directory = TempDir::new().unwrap();
    let input = file(&directory, "invalid.json", bytes);
    let plan = PlanBuilder::scan_json(vec![input], &[], schema_ref! { nullable "value": STRING })
        .unwrap()
        .build()
        .unwrap();
    let io = RecordingIo::new();
    let mut data = ArrowFilePlanExecutor::new(io)
        .execute_op(Operation::QueryPlan(plan))
        .unwrap()
        .into_data()
        .unwrap();
    assert!(data.next().unwrap().is_err());
}

#[test]
fn empty_scan_returns_no_rows_and_no_io() {
    let io = RecordingIo::new();
    let plan = PlanBuilder::scan_json(
        Vec::<FileMeta>::new(),
        &[],
        schema_ref! { nullable "value": LONG },
    )
    .unwrap()
    .build()
    .unwrap();
    assert!(
        batches(
            ArrowFilePlanExecutor::new(io.clone())
                .execute_op(Operation::QueryPlan(plan))
                .unwrap()
        )
        .is_empty()
    );
    assert!(io.reads.lock().unwrap().is_empty());
}

#[rstest]
#[case("app-txn-no-checkpoint")]
#[case("app-txn-checkpoint")]
#[case("v2-json-sidecars-struct-stats-only")]
#[case("v2-parquet-sidecars-struct-stats-only")]
fn independent_snapshot_reference_matches_without_query_callbacks(#[case] table: &str) {
    let (_reference, expected, _directory) = load_test_table(table).unwrap();
    let io = RecordingIo::new();
    let engine = PlanBasedEngine::new(None, Arc::new(ArrowFilePlanExecutor::new(io.clone())));
    let actual = Snapshot::builder_for(expected.table_root().clone())
        .build(&engine)
        .unwrap();
    assert_eq!(actual.version(), expected.version());
    assert_eq!(actual.schema(), expected.schema());
    assert_eq!(
        actual.table_configuration().protocol(),
        expected.table_configuration().protocol()
    );
    // Explicitly bypass any CRC so this assertion exercises actual JSON replay.
    let replay = actual
        .log_segment()
        .read_protocol_metadata_opt(&engine, None)
        .unwrap();
    assert_eq!(
        replay.metadata.as_ref(),
        Some(actual.table_configuration().metadata())
    );
    assert!(!io.reads.lock().unwrap().is_empty());
}

#[test]
fn cancellation_stops_before_reading_another_file() {
    let directory = TempDir::new().unwrap();
    let first = file(&directory, "first.json", b"{\"value\":1}\n");
    let second = file(&directory, "second.json", b"{\"value\":2}\n");
    let io = RecordingIo::new();
    let engine = PlanBasedEngine::new(None, Arc::new(ArrowFilePlanExecutor::new(io.clone())));
    let token = Arc::new(crate::unit_test_utils::TestCancellationToken::default());
    let mut data = engine
        .json_handler()
        .read_json_files_with_cancellation(
            &[first.clone(), second],
            schema_ref! { nullable "value": LONG },
            None,
            Some(token.clone()),
        )
        .unwrap();
    assert_eq!(data.next().unwrap().unwrap().len(), 1);
    token.cancel();
    let error = data.next().unwrap().err().unwrap();
    assert!(matches!(error.without_backtrace(), KernelError::Cancelled));
    assert_eq!(*io.reads.lock().unwrap(), vec![first.location]);
    assert!(data.next().is_none());
}

#[test]
fn nullable_struct_children_receive_parent_null_masks() {
    let directory = TempDir::new().unwrap();
    let input = file(
        &directory,
        "nested.json",
        b"{\"nested\":null}\n{\"nested\":{\"value\":1}}\n",
    );
    let child = StructType::try_new([StructField::nullable("value", DataType::LONG)]).unwrap();
    let schema = Arc::new(StructType::try_new([StructField::nullable("nested", child)]).unwrap());
    let plan = PlanBuilder::scan_json(vec![input], &[], schema)
        .unwrap()
        .build()
        .unwrap();
    let result = batches(
        ArrowFilePlanExecutor::new(RecordingIo::new())
            .execute_op(Operation::QueryPlan(plan))
            .unwrap(),
    );
    let nested = result[0]
        .column(0)
        .as_any()
        .downcast_ref::<crate::arrow::array::StructArray>()
        .unwrap();
    assert!(nested.is_null(0));
    assert!(nested.column(0).is_null(0));
    assert!(!nested.column(0).is_null(1));
}

#[test]
fn relational_plans_are_rejected_without_delegation() {
    let directory = TempDir::new().unwrap();
    let input = file(&directory, "input.json", b"{\"value\":1}\n");
    let plan = PlanBuilder::scan_json(vec![input], &[], schema_ref! { nullable "value": LONG })
        .unwrap()
        .filter(Arc::new(crate::expressions::Predicate::TRUE))
        .unwrap()
        .build()
        .unwrap();
    assert!(plan.nodes.len() > 1);
    let io = RecordingIo::new();
    let error = ArrowFilePlanExecutor::new(io.clone())
        .execute_op(Operation::QueryPlan(plan))
        .err()
        .unwrap();
    assert!(matches!(
        error.without_backtrace(),
        KernelError::Unsupported(_)
    ));
    assert!(io.reads.lock().unwrap().is_empty());
}

#[test]
fn snappy_parquet_projection_constants_row_indexes_and_footer() {
    let directory = TempDir::new().unwrap();
    let input = RecordBatch::try_from_iter(vec![
        (
            "value",
            Arc::new(Int64Array::from(vec![Some(3), None, Some(7)])) as ArrayRef,
        ),
        (
            "ignored",
            Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut bytes = Vec::new();
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut writer = ArrowWriter::try_new(&mut bytes, input.schema(), Some(properties)).unwrap();
    writer.write(&input).unwrap();
    writer.close().unwrap();
    let meta = file(&directory, "input.parquet", &bytes);
    let schema = Arc::new(
        StructType::try_new([
            StructField::create_metadata_column("row_index", MetadataColumnSpec::RowIndex),
            StructField::not_null("version", DataType::LONG),
            StructField::nullable("value", DataType::LONG),
            StructField::nullable("missing", DataType::STRING),
            StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath),
        ])
        .unwrap(),
    );
    let scan = ScanFile {
        meta: meta.clone(),
        file_constants: vec![12_i64.into()],
    };
    let plan = PlanBuilder::scan_parquet(vec![scan], &["version"], schema)
        .unwrap()
        .build()
        .unwrap();
    let io = RecordingIo::new();
    let executor = ArrowFilePlanExecutor::new(io.clone());
    let output = batches(executor.execute_op(Operation::QueryPlan(plan)).unwrap());
    assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    let mut values = Vec::new();
    let mut indexes = Vec::new();
    for batch in output {
        let idx = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        indexes.extend(idx.values().iter().copied());
        let version = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(version.values().iter().all(|value| *value == 12));
        let data = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        values.extend(data.iter());
        assert_eq!(batch.column(3).null_count(), batch.num_rows());
        let paths = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(
            paths
                .iter()
                .all(|path| path == Some(meta.location.as_str()))
        );
    }
    assert_eq!(indexes, vec![0, 1, 2]);
    assert_eq!(values, vec![Some(3), None, Some(7)]);
    let footer = executor
        .execute_op(Operation::IoOperation(IoOperation::ParquetFooter {
            file: meta.clone(),
        }))
        .unwrap()
        .into_parquet_footer()
        .unwrap();
    assert_eq!(
        footer
            .schema
            .fields()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["value", "ignored"]
    );
    assert_eq!(
        *io.reads.lock().unwrap(),
        vec![meta.location.clone(), meta.location]
    );
}

#[test]
fn corrupt_parquet_footer_never_delegates_metadata_parsing() {
    let directory = TempDir::new().unwrap();
    let meta = file(&directory, "corrupt.parquet", b"invalid parquet metadata");
    let io = RecordingIo::new();
    let result = ArrowFilePlanExecutor::new(io.clone()).execute_op(Operation::IoOperation(
        IoOperation::ParquetFooter { file: meta.clone() },
    ));
    assert!(result.is_err());
    assert_eq!(*io.reads.lock().unwrap(), vec![meta.location]);
}
