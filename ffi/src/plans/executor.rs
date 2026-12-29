//! This module provides an FFI-backed implementation of the [`PlanExecutor`] trait (allowing plan
//! execution to happen outside of Rust).
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use delta_kernel::plans::proto::schema as proto_schema;
use delta_kernel::plans::{Plan, PlanExecutorCapabilities, RelationRef};
use delta_kernel::schema::StructType;
use delta_kernel::{KernelError, KernelResult, Operation, ParquetFooter, PlanExecutor, PlanResult};
use delta_kernel_ffi_macros::handle_descriptor;
use prost::Message as _;

use crate::error::EngineExecResult;
use crate::plans::iter::{FfiBytesIter, FfiEngineDataIter, FfiFileMetaIter};
use crate::plans::result::{CParquetFooter, CPlanResult};
use crate::{
    KernelBytesSlice, KernelStringSlice, NullableCvoid, kernel_bytes_slice, kernel_string_slice,
};

pub(crate) const RETAINED_ID_PREFIX: &str = "__kernel_";
static NEXT_RELATION_ID: AtomicU64 = AtomicU64::new(0);

/// A shared (`Arc`-like) handle to an [`PlanExecutor`].
#[handle_descriptor(target=dyn PlanExecutor, mutable=false)]
pub struct SharedPlanExecutor;

/// Executes the protobuf-encoded [`Operation`] in `plan_proto` using the registered `context`.
///
/// Borrow `plan_proto` and `out` only for this call. Kernel initializes `out` to
/// [`EngineExecResult::Uninit`] and takes ownership of the result written before return.
pub type CExecuteOpFn = extern "C" fn(
    context: NullableCvoid,
    plan_proto: KernelBytesSlice,
    out: *mut EngineExecResult<CPlanResult>,
);

/// Executes a query and retains its result under the opaque UTF-8 identifier `id`.
///
/// Decode `plan_proto` as a `delta.kernel.operation.Operation` with `query_plan` set.
/// Borrow `id`, `plan_proto` and `out` only for this call. Copy the ID before returning and
/// use it verbatim to resolve later relation references.
/// On success, write `EngineExecResult::Success(CPlanResult::Unit)`.
/// Kernel releases any other success result and reports a type mismatch.
///
/// IDs are unique across executors in the process. To track which results belong to a commit,
/// use a separate callback context per concurrent commit or serialize commits sharing a context.
/// Callbacks may run on different threads. Release the commit's retained results when it returns,
/// including on error. Kernel sends no release notification.
pub type CRetainPlanFn = extern "C" fn(
    context: NullableCvoid,
    id: KernelStringSlice,
    plan_proto: KernelBytesSlice,
    out: *mut EngineExecResult<CPlanResult>,
);

/// A [`PlanExecutor`] implementation that forwards each [`Operation`] to a C callback.
///
/// Use [`get_plan_executor_with_retention`](super::get_plan_executor_with_retention) for
/// declarative commits that retain intermediate query results.
pub struct FfiPlanExecutor {
    context: NullableCvoid,
    callback: CExecuteOpFn,
    retain: Option<CRetainPlanFn>,
    capabilities: PlanExecutorCapabilities,
}

impl FfiPlanExecutor {
    /// The context and callbacks must satisfy the thread-safety and lifetime requirements
    /// of [`get_plan_executor`](super::get_plan_executor).
    pub(crate) fn new(
        context: NullableCvoid,
        callback: CExecuteOpFn,
        retain: Option<CRetainPlanFn>,
        capabilities: PlanExecutorCapabilities,
    ) -> Self {
        Self {
            context,
            callback,
            retain,
            capabilities,
        }
    }

    pub(crate) fn require_retention(&self) -> KernelResult<CRetainPlanFn> {
        self.retain.ok_or_else(|| {
            KernelError::unsupported("This executor does not support retaining relations")
        })
    }
}

// SAFETY: the engine is expected to provide thread-safe context + callback function pointers.
unsafe impl Send for FfiPlanExecutor {}
unsafe impl Sync for FfiPlanExecutor {}

impl PlanExecutor for FfiPlanExecutor {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        self.capabilities
    }

    fn execute_and_retain(&self, name: &str, plan: Plan) -> KernelResult<RelationRef> {
        let retain = self.require_retention()?;
        let counter = NEXT_RELATION_ID
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| KernelError::internal_error("relation id space exhausted"))?;
        let id = format!("{RETAINED_ID_PREFIX}{name}-{counter}");
        let schema = plan.schema.clone();
        let bytes = Operation::QueryPlan(plan).to_proto_bytes();
        let mut out = EngineExecResult::Uninit;
        retain(
            self.context,
            kernel_string_slice!(id),
            kernel_bytes_slice!(bytes),
            &mut out,
        );
        out.into_plan_result("execute_and_retain")?.into_unit()?;
        Ok(RelationRef::new(id, schema))
    }

    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        let plan_proto_bytes = op.to_proto_bytes();
        let plan_proto_slice = kernel_bytes_slice!(plan_proto_bytes);

        let mut out = EngineExecResult::Uninit;
        (self.callback)(self.context, plan_proto_slice, &mut out);
        out.into_plan_result("execute_op")
    }
}

impl EngineExecResult<CPlanResult> {
    // Take ownership of callback resources before checking the expected result type.
    fn into_plan_result(self, callback: &str) -> KernelResult<PlanResult> {
        let plan_result = match self {
            EngineExecResult::Success(plan) => plan,
            EngineExecResult::Failure(err) => return Err(err.into()),
            EngineExecResult::Uninit => {
                return Err(KernelError::internal_error(format!(
                    "FFI engine returned from {callback} upcall without writing the plan result"
                )));
            }
        };
        match plan_result {
            CPlanResult::Unit => Ok(PlanResult::Unit),
            CPlanResult::Data(it) => Ok(PlanResult::Data(Box::new(FfiEngineDataIter::new(it)))),
            CPlanResult::FileMeta(it) => {
                Ok(PlanResult::FileMeta(Box::new(FfiFileMetaIter::new(it))))
            }
            CPlanResult::Bytes(it) => Ok(PlanResult::Bytes(Box::new(FfiBytesIter::new(it)))),
            CPlanResult::ParquetFooter(footer) => {
                Ok(PlanResult::ParquetFooter(decode_parquet_footer(footer)?))
            }
        }
    }
}

/// Convert a [`CParquetFooter`] into a kernel [`ParquetFooter`].
///
/// Consumes the embedded [`ExclusiveRustBytes`](crate::ExclusiveRustBytes) handle carrying
/// the proto-serialized schema, returning an error if the bytes are not a valid schema proto
/// message.
fn decode_parquet_footer(footer: CParquetFooter) -> KernelResult<ParquetFooter> {
    let CParquetFooter { schema_proto } = footer;
    // SAFETY: ExclusiveRustBytes should only have a single owner, so consuming here is safe.
    let bytes = *unsafe { schema_proto.into_inner() };
    let proto =
        proto_schema::StructType::decode(bytes.as_slice()).map_err(KernelError::generic_err)?;
    let schema = Arc::new(StructType::try_from(proto)?);
    Ok(ParquetFooter { schema })
}

#[cfg(test)]
mod tests {
    use std::ptr::NonNull;
    use std::sync::{Arc, Mutex};

    use delta_kernel::KernelError;
    use delta_kernel::arrow::array::ffi::FFI_ArrowArray;
    use delta_kernel::plans::proto::{operation as proto, schema as proto_schema};
    use delta_kernel::schema::{DataType as KernelDataType, schema};
    use prost::Message;
    use rstest::rstest;
    use url::Url;

    use super::*;
    use crate::error::{EngineExecError, FFIKernelError};
    use crate::handle::Handle;
    use crate::plans::iter::{CBytesIterator, CEngineDataIterator, CFileMetaIterator};
    use crate::plans::result::CParquetFooter;
    use crate::plans::{FfiPlanExecutorCapabilities, get_plan_executor};
    use crate::{
        ExclusiveEngineData, ExclusiveRustString, OptionalValue, allocate_kernel_bytes,
        kernel_bytes_slice,
    };

    extern "C" fn noop_free(_state: NullableCvoid) {}

    /// Mock callback that pulls a pre-configured `CPlanResult` out of a `Mutex<Option<_>>`
    /// stashed in `context` and writes it into the out pointer as an `EngineExecResult::Success`.
    extern "C" fn mock_execute_op(
        context: NullableCvoid,
        _plan_proto: KernelBytesSlice,
        out: *mut EngineExecResult<CPlanResult>,
    ) {
        let cell = unsafe { &*(context.unwrap().as_ptr() as *const Mutex<Option<CPlanResult>>) };
        let plan = cell
            .lock()
            .unwrap()
            .take()
            .expect("mock_execute_op invoked more than once");
        unsafe { out.write(EngineExecResult::Success(plan)) };
    }

    /// Executes a dummy plan operation against a `PlanExecutor` whose callback returns the given
    /// `expected_plan_result`, returning the raw result of `execute_op`.
    fn try_execute_dummy_op(expected_plan_result: CPlanResult) -> KernelResult<PlanResult> {
        let cell: Mutex<Option<CPlanResult>> = Mutex::new(Some(expected_plan_result));
        let context = Some(NonNull::from_ref(&cell).cast());
        let executor = unsafe {
            get_plan_executor(context, mock_execute_op, FfiPlanExecutorCapabilities::Full)
        };
        let plan_executor: Arc<dyn PlanExecutor> = unsafe { executor.into_inner() };

        // Construct a dummy op because we don't actually care about the plan bytes here.
        let url = Url::parse("memory:///table/").unwrap();
        let op = Operation::IoOperation(delta_kernel::IoOperation::file_listing(url, None));

        plan_executor.execute_op(op)
    }

    /// Like [`try_execute_dummy_op`], but asserts the operation succeeds and returns the
    /// resulting `PlanResult` for further validation.
    fn execute_dummy_op(expected_plan_result: CPlanResult) -> PlanResult {
        try_execute_dummy_op(expected_plan_result).expect("execute_op succeeds")
    }

    #[test]
    fn execute_op_unit_variant() {
        execute_dummy_op(CPlanResult::Unit)
            .into_unit()
            .expect("Unit variant");
    }

    extern "C" fn fail_execute_op(
        _context: NullableCvoid,
        _plan_proto: KernelBytesSlice,
        out: *mut EngineExecResult<CPlanResult>,
    ) {
        let message: Handle<ExclusiveRustString> = Box::new("kaboom".to_string()).into();
        let err = EngineExecError {
            etype: FFIKernelError::UnsupportedError,
            message,
        };
        unsafe { out.write(EngineExecResult::Failure(err)) };
    }

    #[test]
    fn execute_op_surfaces_engine_failure() {
        let executor =
            unsafe { get_plan_executor(None, fail_execute_op, FfiPlanExecutorCapabilities::Full) };
        let plan_executor: Arc<dyn PlanExecutor> = unsafe { executor.into_inner() };

        let url = Url::parse("memory:///table/").unwrap();
        let op = Operation::IoOperation(delta_kernel::IoOperation::file_listing(url, None));

        let Err(err) = plan_executor.execute_op(op) else {
            panic!("execute_op should surface the engine failure");
        };
        assert!(
            matches!(err, KernelError::Unsupported(ref msg) if msg == "kaboom"),
            "expected KernelError::Unsupported(\"kaboom\"), got {err:?}"
        );
    }

    extern "C" fn noop_execute_op(
        _context: NullableCvoid,
        _plan_proto: KernelBytesSlice,
        _out: *mut EngineExecResult<CPlanResult>,
    ) {
    }

    #[test]
    fn execute_op_surfaces_uninitialized_out() {
        let executor =
            unsafe { get_plan_executor(None, noop_execute_op, FfiPlanExecutorCapabilities::Full) };
        let plan_executor: Arc<dyn PlanExecutor> = unsafe { executor.into_inner() };

        let url = Url::parse("memory:///table/").unwrap();
        let op = Operation::IoOperation(delta_kernel::IoOperation::file_listing(url, None));

        let Err(err) = plan_executor.execute_op(op) else {
            panic!("execute_op should surface an error when the engine does not write the result");
        };
        assert!(
            err.to_string().contains(
                "FFI engine returned from execute_op upcall without writing the plan result"
            ),
            "expected the engine-did-not-write message, got {err}"
        );
    }

    extern "C" fn empty_data_next(
        _state: NullableCvoid,
        out: *mut OptionalValue<EngineExecResult<Handle<ExclusiveEngineData>>>,
    ) {
        unsafe { out.write(OptionalValue::None) };
    }

    #[test]
    fn execute_op_data_variant() {
        let iter = CEngineDataIterator {
            state: None,
            next: empty_data_next,
            free: noop_free,
        };
        let mut data_iter = execute_dummy_op(CPlanResult::Data(iter))
            .into_data()
            .expect("Data variant");
        assert!(data_iter.next().is_none(), "empty data iterator");
    }

    #[test]
    fn execute_op_file_meta_variant() {
        extern "C" fn empty_file_meta_next(
            _state: NullableCvoid,
            out: *mut OptionalValue<EngineExecResult<FFI_ArrowArray>>,
        ) {
            unsafe { out.write(OptionalValue::None) };
        }

        let iter = CFileMetaIterator {
            state: None,
            next: empty_file_meta_next,
            free: noop_free,
        };
        let mut file_meta_iter = execute_dummy_op(CPlanResult::FileMeta(iter))
            .into_file_meta()
            .expect("FileMeta variant");
        assert!(file_meta_iter.next().is_none(), "empty file meta iterator");
    }

    #[test]
    fn execute_op_bytes_variant() {
        extern "C" fn empty_bytes_next(
            _state: NullableCvoid,
            out: *mut OptionalValue<EngineExecResult<FFI_ArrowArray>>,
        ) {
            unsafe { out.write(OptionalValue::None) };
        }

        let iter = CBytesIterator {
            state: None,
            next: empty_bytes_next,
            free: noop_free,
        };
        let mut bytes_iter = execute_dummy_op(CPlanResult::Bytes(iter))
            .into_bytes()
            .expect("Bytes variant");
        assert!(bytes_iter.next().is_none(), "empty bytes iterator");
    }

    #[test]
    fn execute_op_parquet_footer_variant() {
        let schema = schema! { nullable "id": INTEGER };
        let bytes = proto_schema::StructType::from(&schema).encode_to_vec();
        let schema_proto = unsafe { allocate_kernel_bytes(kernel_bytes_slice!(bytes)) };
        let footer = CParquetFooter { schema_proto };
        let footer = execute_dummy_op(CPlanResult::ParquetFooter(footer))
            .into_parquet_footer()
            .expect("ParquetFooter variant");
        assert_eq!(footer.schema.fields().count(), 1);
        let id_field = footer.schema.field("id").expect("id field");
        assert_eq!(id_field.data_type(), &KernelDataType::INTEGER);
        assert!(id_field.is_nullable());
    }

    #[test]
    fn execute_op_parquet_footer_rejects_invalid_schema_bytes() {
        // Bytes that are not a valid proto-encoded `StructType` message.
        let bytes = vec![0xffu8; 8];
        let schema_proto = unsafe { allocate_kernel_bytes(kernel_bytes_slice!(bytes)) };
        let footer = CParquetFooter { schema_proto };

        let Err(err) = try_execute_dummy_op(CPlanResult::ParquetFooter(footer)) else {
            panic!("invalid schema proto bytes should fail to decode");
        };
        assert!(
            matches!(err, KernelError::GenericError { .. }),
            "expected a proto decode error, got {err:?}"
        );
    }

    fn empty_query() -> KernelResult<Plan> {
        let schema = Arc::new(schema! { nullable "id": INTEGER });
        delta_kernel::PlanBuilder::values(schema, vec![])?.build()
    }

    extern "C" fn noop_retain(
        _context: NullableCvoid,
        _id: KernelStringSlice,
        _plan: KernelBytesSlice,
        _out: *mut EngineExecResult<CPlanResult>,
    ) {
    }

    extern "C" fn fail_retain(
        context: NullableCvoid,
        _id: KernelStringSlice,
        plan: KernelBytesSlice,
        out: *mut EngineExecResult<CPlanResult>,
    ) {
        fail_execute_op(context, plan, out);
    }

    #[rstest]
    #[case::missing_callback(
        None,
        FFIKernelError::UnsupportedError,
        "does not support retaining relations"
    )]
    #[case::uninitialized(
        Some(noop_retain as CRetainPlanFn),
        FFIKernelError::InternalError,
        "execute_and_retain"
    )]
    #[case::engine_failure(
        Some(fail_retain as CRetainPlanFn),
        FFIKernelError::UnsupportedError,
        "kaboom"
    )]
    fn retention_reports_callback_errors(
        #[case] retain: Option<CRetainPlanFn>,
        #[case] expected: FFIKernelError,
        #[case] message: &str,
    ) -> KernelResult<()> {
        // GIVEN: retention is missing, fails, or leaves the result uninitialized.
        let executor = FfiPlanExecutor::new(
            None,
            noop_execute_op,
            retain,
            PlanExecutorCapabilities::Full,
        );
        let plan = empty_query()?;

        // WHEN: the transaction requests a retained relation.
        let error = executor.execute_and_retain("commit", plan).unwrap_err();

        // THEN: only an unwritten result is an internal error.
        assert_eq!(FFIKernelError::from(&error), expected);
        assert!(error.to_string().contains(message));
        Ok(())
    }

    #[test]
    fn retention_assigns_named_ids_across_queries_and_executors() -> KernelResult<()> {
        extern "C" fn retain(
            context: NullableCvoid,
            id: KernelStringSlice,
            plan: KernelBytesSlice,
            out: *mut EngineExecResult<CPlanResult>,
        ) {
            // SAFETY: the test owns the cell and the executor borrows the bytes for this call.
            let cell = unsafe { context.unwrap().cast::<Mutex<(String, Vec<u8>)>>().as_ref() };
            let id = unsafe { id.try_to_string() }.unwrap();
            let bytes = unsafe { std::slice::from_raw_parts(plan.ptr, plan.len) };
            *cell.lock().unwrap() = (id, bytes.to_vec());
            unsafe { out.write(EngineExecResult::Success(CPlanResult::Unit)) };
        }

        // GIVEN: a callback that captures the relation ID and query bytes.
        let cell = Mutex::new((String::new(), Vec::<u8>::new()));
        let context = Some(NonNull::from_ref(&cell).cast());
        let make_executor = || unsafe {
            crate::plans::get_plan_executor_with_retention(
                context,
                noop_execute_op,
                retain,
                FfiPlanExecutorCapabilities::Full,
            )
            .into_inner()
        };
        let first = make_executor();
        let second = make_executor();
        let plan = empty_query()?;
        let expected = Operation::QueryPlan(plan.clone()).to_proto_bytes();

        // WHEN: two executors retain queries with repeated and distinct names.
        let mut previous = None;
        for (executor, name) in [
            (&first, "commitInfo"),
            (&first, "commit_actions"),
            (&second, "commitInfo"),
        ] {
            let relation = executor.execute_and_retain(name, plan.clone())?;

            // THEN: the callback and reference share a named ID with a process-wide counter.
            let (id, bytes) = &*cell.lock().unwrap();
            let (prefix, counter) = id.rsplit_once('-').expect("expected name-counter");
            assert_eq!(prefix, format!("__kernel_{name}"));
            let counter = counter.parse::<u64>().unwrap();
            assert!(previous.is_none_or(|last| counter > last));
            previous = Some(counter);
            assert_eq!(relation.id(), id);
            assert_eq!(relation.schema(), &plan.schema);
            assert_eq!(bytes, &expected);
        }
        Ok(())
    }

    #[test]
    fn retention_releases_an_unexpected_iterator() -> KernelResult<()> {
        extern "C" fn free(state: NullableCvoid) {
            // SAFETY: the counter outlives the executor.
            let count = unsafe { state.unwrap().cast::<AtomicU64>().as_ref() };
            count.fetch_add(1, Ordering::Relaxed);
        }

        extern "C" fn retain(
            state: NullableCvoid,
            _: KernelStringSlice,
            _: KernelBytesSlice,
            out: *mut EngineExecResult<CPlanResult>,
        ) {
            let iter = CEngineDataIterator {
                state,
                next: empty_data_next,
                free,
            };
            unsafe { out.write(EngineExecResult::Success(CPlanResult::Data(iter))) };
        }

        // GIVEN: the callback returns an owned iterator instead of Unit.
        let count = AtomicU64::new(0);
        let context = Some(NonNull::from_ref(&count).cast());
        let executor = FfiPlanExecutor::new(
            context,
            noop_execute_op,
            Some(retain),
            PlanExecutorCapabilities::Full,
        );
        let plan = empty_query()?;

        // WHEN: Kernel rejects the unexpected result.
        let error = executor.execute_and_retain("commit", plan).unwrap_err();

        // THEN: the iterator is released exactly once.
        assert!(matches!(
            error.without_backtrace(),
            KernelError::PlanResultTypeMismatch { .. }
        ));
        assert_eq!(count.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn execute_op_passes_serialized_operation_bytes() {
        extern "C" fn validate_op(
            _context: NullableCvoid,
            plan_proto: KernelBytesSlice,
            out: *mut EngineExecResult<CPlanResult>,
        ) {
            let bytes = unsafe { std::slice::from_raw_parts(plan_proto.ptr, plan_proto.len) };
            let op = proto::Operation::decode(bytes).expect("decode Operation proto");
            let Some(proto::operation::Op::Io(io)) = op.op else {
                panic!("expected an IoOperation");
            };
            let Some(proto::io_operation::Op::FileListing(file_listing)) = io.op else {
                panic!("expected a FileListing");
            };
            assert_eq!(file_listing.url, "memory:///table/");
            assert!(file_listing.end.is_none());
            unsafe { out.write(EngineExecResult::Success(CPlanResult::Unit)) };
        }

        let executor =
            unsafe { get_plan_executor(None, validate_op, FfiPlanExecutorCapabilities::Full) };
        let plan_executor: Arc<dyn PlanExecutor> = unsafe { executor.into_inner() };

        let url = Url::parse("memory:///table/").unwrap();
        let op = Operation::IoOperation(delta_kernel::IoOperation::file_listing(url, None));

        plan_executor
            .execute_op(op)
            .expect("execute_op succeeds")
            .into_unit()
            .expect("Unit variant");
    }
}
