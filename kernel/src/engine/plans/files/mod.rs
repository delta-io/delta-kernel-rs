//! File-scan plans decoded into Arrow through raw connector I/O.

use std::sync::Arc;

use bytes::Bytes;
use itertools::Itertools as _;

use crate::arrow::datatypes::Schema as ArrowSchema;
use crate::engine::arrow_conversion::TryIntoArrow as _;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::file_read::{
    JsonReadContext, parquet_batches, parquet_footer, scan_batch,
};
use crate::engine::arrow_utils::fix_record_batch_nested_null_masks;
use crate::plans::ir::nodes::{Operator, ScanFile};
use crate::plans::ir::plan::Plan;
use crate::plans::{IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult};
use crate::schema::{SchemaRef, StructType};
use crate::{EngineData, FileMeta, KernelError, KernelResult, KernelResultIterator};

/// Executes file scans in Arrow while delegating byte and metadata I/O to a connector.
///
/// Declares [`PlanExecutorCapabilities::IoOnly`], so Kernel performs protocol replay rather than
/// sending general relational plans to the connector. File order and row order are preserved;
/// I/O errors are produced when the corresponding file is consumed. General relational plans are
/// unsupported and are never forwarded to the connector.
///
/// The I/O delegate must return one byte result for each requested file slice. Scans request whole
/// files, one at a time. The returned data owns its buffers independently of the connector.
pub struct ArrowFilePlanExecutor {
    io: Arc<dyn PlanExecutor>,
}

impl ArrowFilePlanExecutor {
    /// Wraps an executor whose I/O operations access the connector's storage.
    pub fn new(io: Arc<dyn PlanExecutor>) -> Self {
        Self { io }
    }

    fn execute_query(&self, plan: Plan) -> KernelResult<PlanResult> {
        if plan.nodes.len() != 1 || !plan.nodes[0].inputs.is_empty() {
            return Err(KernelError::unsupported(
                "Arrow file executor requires a file-scan plan",
            ));
        }
        let node = plan.nodes.into_iter().next().ok_or_else(|| {
            KernelError::unsupported("Arrow file executor requires a file-scan plan")
        })?;
        match node.op {
            Operator::ScanJson(scan) if scan.schema == plan.schema => {
                self.read_files(scan.files, scan.file_constant_columns, scan.schema, false)
            }
            Operator::Values(values) if values.rows.is_empty() && values.schema == plan.schema => {
                Ok(PlanResult::Data(Box::new(std::iter::empty())))
            }
            Operator::ScanParquet(scan) if scan.schema == plan.schema => {
                self.read_files(scan.files, scan.file_constant_columns, scan.schema, true)
            }
            _ => Err(KernelError::unsupported(
                "Arrow file executor requires a file-scan plan",
            )),
        }
    }

    fn read_files(
        &self,
        files: Vec<ScanFile>,
        constant_columns: Vec<String>,
        schema: SchemaRef,
        parquet: bool,
    ) -> KernelResult<PlanResult> {
        let read_schema = Arc::new(StructType::try_new(
            schema
                .fields()
                .filter(|f| !constant_columns.contains(f.name()))
                .cloned(),
        )?);
        let output_schema: Arc<ArrowSchema> = Arc::new(schema.as_ref().try_into_arrow()?);
        let io = self.io.clone();
        let constants = Arc::new(constant_columns);
        let mut json_context: Option<JsonReadContext> = None;
        let data = files
            .into_iter()
            .map(move |file| {
                let bytes = read_file(io.as_ref(), &file.meta)?;
                let batches: Box<dyn KernelResultIterator<ArrowEngineData>> = if parquet {
                    Box::new(parquet_batches(
                        bytes,
                        read_schema.clone(),
                        None,
                        file.meta.location.to_string(),
                    )?)
                } else {
                    let context = match &mut json_context {
                        Some(context) => context,
                        slot @ None => slot.insert(JsonReadContext::try_new(&read_schema)?),
                    };
                    Box::new(context.read_file(bytes, file.meta.location.to_string())?)
                };
                let schema = schema.clone();
                let output_schema = output_schema.clone();
                let constants = constants.clone();
                let batches = batches.map(move |batch| {
                    let batch = scan_batch(
                        batch?.into(),
                        &schema,
                        &constants,
                        &file.file_constants,
                        &output_schema,
                    )?;
                    let batch = fix_record_batch_nested_null_masks(batch)?;
                    Ok(Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>)
                });
                Ok(Box::new(batches) as Box<dyn KernelResultIterator<Box<dyn EngineData>>>)
            })
            .flatten_ok()
            .map(Result::flatten);
        Ok(PlanResult::Data(Box::new(data)))
    }
}

impl PlanExecutor for ArrowFilePlanExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::QueryPlan(plan) => self.execute_query(plan),
            Operation::IoOperation(IoOperation::ParquetFooter { file }) => {
                let data = read_file(self.io.as_ref(), &file)?;
                Ok(PlanResult::ParquetFooter(parquet_footer(data)?))
            }
            operation @ Operation::IoOperation(_) => self.io.execute_op(operation),
        }
    }

    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::IoOnly
    }
}

fn read_file(io: &dyn PlanExecutor, file: &FileMeta) -> KernelResult<Bytes> {
    let mut input = io
        .execute_op(Operation::IoOperation(IoOperation::read_bytes(vec![(
            file.location.clone(),
            None,
        )])))?
        .into_bytes()?;
    let bytes = input
        .next()
        .ok_or_else(|| KernelError::generic("file read returned no data"))??;
    if input.next().is_some() {
        return Err(KernelError::generic(
            "file read returned more than one result",
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests;
