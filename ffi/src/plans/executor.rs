//! This module provides an FFI-backed implementation of the [`PlanExecutor`] trait (allowing plan
//! execution to happen outside of Rust).
use std::sync::Arc;

use delta_kernel::plans::PlanExecutorCapabilities;
use delta_kernel::plans::proto::schema as proto_schema;
use delta_kernel::schema::StructType;
use delta_kernel::{KernelError, KernelResult, Operation, ParquetFooter, PlanExecutor, PlanResult};
use delta_kernel_ffi_macros::handle_descriptor;
use prost::Message as _;

use crate::error::EngineExecResult;
use crate::handle::Handle;
use crate::plans::file_namer::{FileNamersScope, SharedFileNamers};
use crate::plans::iter::{FfiBytesIter, FfiEngineDataIter, FfiFileMetaIter};
use crate::plans::result::{CParquetFooter, CPlanResult};
use crate::{KernelBytesSlice, NullableCvoid, kernel_bytes_slice};

/// A shared (`Arc`-like) handle to an [`PlanExecutor`].
#[handle_descriptor(target=dyn PlanExecutor, mutable=false)]
pub struct SharedPlanExecutor;

/// C callback, provided by the Engine, for executing an [`Operation`].
///
/// `context` - an opaque pointer, originally passed to
/// [`get_plan_executor`](super::get_plan_executor).
/// `plan_proto` - a byte slice containing the proto-serialized representation of an [`Operation`]
/// `out` - an out pointer into which the engine writes the result.
///
/// Since the out result is written to caller (Kernel) provided memory, the kernel will also be
/// responsible for freeing it. Kernel will pre-initialize the out pointer to
/// [`EngineExecResult::Uninit`] before handing it to the engine upcall.
pub type CExecuteOpFn = extern "C" fn(
    context: NullableCvoid,
    plan_proto: KernelBytesSlice,
    out: *mut EngineExecResult<CPlanResult>,
);

/// Executes an operation with its scoped filename callback bindings.
///
/// `plan_proto` is borrowed only until the callback returns. `file_namers` is a borrowed shared
/// handle bound to the original `Plan.nodes` indices in those bytes. Kernel retains it until the
/// returned result iterator, including its `free` callback, is destroyed. Use
/// [`clone_file_namers`](super::file_namer::clone_file_namers) for asynchronous tasks that outlive
/// that result; release owned clones with
/// [`free_file_namers`](super::file_namer::free_file_namers).
/// Never free the borrowed handle. Copy plan bytes if they are needed after this callback.
/// For a non-streaming result or execution failure, the borrowed handle expires when execution
/// returns; clone it before returning from the callback if any task still needs it.
///
/// `context` and `out` have the same contract as [`CExecuteOpFn`]. Callbacks and their state must
/// support concurrent calls and evaluation of filename bindings.
pub type CExecuteScopedOpFn = extern "C" fn(
    context: NullableCvoid,
    plan_proto: KernelBytesSlice,
    file_namers: Handle<SharedFileNamers>,
    out: *mut EngineExecResult<CPlanResult>,
);

enum ExecuteCallback {
    BytesOnly(CExecuteOpFn),
    Scoped(CExecuteScopedOpFn),
}

/// A [`PlanExecutor`] implementation that forwards each [`Operation`] to a C callback.
///
/// Constructed via [`get_plan_executor`](super::get_plan_executor) or
/// [`get_scoped_plan_executor`](super::get_scoped_plan_executor), and released via
/// [`free_plan_executor`](super::free_plan_executor) when not consumed by an engine.
pub struct FfiPlanExecutor {
    context: NullableCvoid,
    callback: ExecuteCallback,
    capabilities: PlanExecutorCapabilities,
}

impl FfiPlanExecutor {
    /// Construct an [`FfiPlanExecutor`] from a context pointer and C callback.
    ///
    /// The `context` pointer and `callback` must satisfy the thread-safety and lifetime
    /// requirements documented on [`get_plan_executor`](super::get_plan_executor).
    pub(crate) fn new(
        context: NullableCvoid,
        callback: CExecuteOpFn,
        capabilities: PlanExecutorCapabilities,
    ) -> Self {
        Self {
            context,
            callback: ExecuteCallback::BytesOnly(callback),
            capabilities,
        }
    }

    pub(crate) fn new_scoped(
        context: NullableCvoid,
        callback: CExecuteScopedOpFn,
        capabilities: PlanExecutorCapabilities,
    ) -> Self {
        Self {
            context,
            callback: ExecuteCallback::Scoped(callback),
            capabilities,
        }
    }
}

// SAFETY: the engine is expected to provide thread-safe context + callback function pointers.
unsafe impl Send for FfiPlanExecutor {}
unsafe impl Sync for FfiPlanExecutor {}

impl PlanExecutor for FfiPlanExecutor {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        self.capabilities
    }

    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        let scope = FileNamersScope::new(&op);
        if matches!(self.callback, ExecuteCallback::BytesOnly(_)) && !scope.is_empty() {
            return Err(KernelError::unsupported(
                "FileNamer bindings require a scoped plan executor",
            ));
        }
        let plan_proto_bytes = op.to_proto_bytes();
        let plan_proto_slice = kernel_bytes_slice!(plan_proto_bytes);

        let mut out = EngineExecResult::Uninit;
        match self.callback {
            ExecuteCallback::BytesOnly(callback) => {
                callback(self.context, plan_proto_slice, &mut out)
            }
            ExecuteCallback::Scoped(callback) => {
                callback(
                    self.context,
                    plan_proto_slice,
                    scope.borrowed_handle(),
                    &mut out,
                );
            }
        }
        let plan_result = match out {
            EngineExecResult::Success(plan) => plan,
            EngineExecResult::Failure(err) => return Err(err.into()),
            EngineExecResult::Uninit => {
                return Err(KernelError::internal_error(
                    "FFI engine returned from execute_op upcall without writing the plan result",
                ));
            }
        };
        match plan_result {
            CPlanResult::Unit => Ok(PlanResult::Unit),
            CPlanResult::Data(it) => Ok(PlanResult::Data(Box::new(ScopedResultIter {
                inner: FfiEngineDataIter::new(it),
                _scope: scope,
            }))),
            CPlanResult::FileMeta(it) => Ok(PlanResult::FileMeta(Box::new(ScopedResultIter {
                inner: FfiFileMetaIter::new(it),
                _scope: scope,
            }))),
            CPlanResult::Bytes(it) => Ok(PlanResult::Bytes(Box::new(ScopedResultIter {
                inner: FfiBytesIter::new(it),
                _scope: scope,
            }))),
            CPlanResult::ParquetFooter(footer) => {
                Ok(PlanResult::ParquetFooter(decode_parquet_footer(footer)?))
            }
        }
    }
}

struct ScopedResultIter<I> {
    // Field order keeps the filename callbacks alive during the engine iterator's destruction.
    inner: I,
    _scope: FileNamersScope,
}

impl<I: Iterator> Iterator for ScopedResultIter<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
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
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, Weak};

    use delta_kernel::KernelError;
    use delta_kernel::arrow::array::ffi::FFI_ArrowArray;
    use delta_kernel::plans::FileNamer;
    use delta_kernel::plans::ir::nodes::{FILES_META_SCHEMA, Values, WriteParquetFiles};
    use delta_kernel::plans::ir::plan::{Plan, PlanNode};
    use delta_kernel::plans::proto::{operation as proto, schema as proto_schema};
    use delta_kernel::schema::{DataType as KernelDataType, schema, schema_ref};
    use prost::Message;
    use rstest::rstest;
    use url::Url;

    use super::*;
    use crate::error::{EngineExecError, ExternResult, FFIKernelError};
    use crate::ffi_test_utils::{TEST_ERROR_ALLOCATORS, recover_error};
    use crate::handle::Handle;
    use crate::plans::file_namer::{clone_file_namers, evaluate_file_namer, free_file_namers};
    use crate::plans::iter::{CBytesIterator, CEngineDataIterator, CFileMetaIterator};
    use crate::plans::result::CParquetFooter;
    use crate::plans::{FfiPlanExecutorCapabilities, get_plan_executor, get_scoped_plan_executor};
    use crate::{
        ExclusiveEngineData, ExclusiveRustString, OptionalValue, allocate_kernel_bytes,
        kernel_bytes_slice,
    };

    extern "C" fn noop_free(_state: NullableCvoid) {}

    fn writer_operation() -> (Operation, Weak<()>) {
        let captured = Arc::new(());
        let weak = Arc::downgrade(&captured);
        let namer = FileNamer::new(move |_| {
            let _keep_alive = &captured;
            Ok("live.parquet".into())
        });
        let schema = schema_ref! { nullable "id": INTEGER };
        let plan = Plan {
            schema: FILES_META_SCHEMA.clone(),
            nodes: vec![
                PlanNode::new(Values::new(schema.clone(), vec![]), vec![]),
                PlanNode::new(
                    WriteParquetFiles::new(schema, Url::parse("memory:///table/").unwrap(), namer),
                    vec![0],
                ),
            ],
        };
        (Operation::QueryPlan(plan), weak)
    }

    fn read_name(scope: &Handle<SharedFileNamers>) -> Result<String, String> {
        let partitions = [];
        let result = unsafe {
            evaluate_file_namer(
                scope.shallow_copy(),
                1,
                kernel_bytes_slice!(partitions),
                &TEST_ERROR_ALLOCATORS,
            )
        };
        match result {
            ExternResult::Ok(bytes) => Ok(String::from_utf8(unsafe { bytes.into_vec() }).unwrap()),
            ExternResult::Err(error) => Err(unsafe { recover_error(error) }.message),
        }
    }

    #[derive(Clone, Copy)]
    enum ScopedResultKind {
        Unit,
        Data,
        FileMeta,
        Bytes,
        Failure,
        Uninit,
        InvalidFooter,
    }

    struct ScopedContext {
        kind: ScopedResultKind,
        fail_next: bool,
        events: Arc<Mutex<Vec<Result<String, String>>>>,
        wire_ok: AtomicBool,
        retain: bool,
        retained: Mutex<Option<Handle<SharedFileNamers>>>,
    }

    impl ScopedContext {
        fn new(kind: ScopedResultKind, fail_next: bool, retain: bool) -> Self {
            Self {
                kind,
                fail_next,
                events: Arc::default(),
                wire_ok: AtomicBool::new(false),
                retain,
                retained: Mutex::default(),
            }
        }
    }

    struct LazyScope {
        borrowed: Handle<SharedFileNamers>,
        events: Arc<Mutex<Vec<Result<String, String>>>>,
        fail_next: bool,
    }

    extern "C" fn scoped_next<T>(
        state: NullableCvoid,
        out: *mut OptionalValue<EngineExecResult<T>>,
    ) {
        let state = unsafe { &*state.unwrap().as_ptr().cast::<LazyScope>() };
        state
            .events
            .lock()
            .unwrap()
            .push(read_name(&state.borrowed));
        let result = if state.fail_next {
            OptionalValue::Some(EngineExecResult::Failure(EngineExecError {
                etype: FFIKernelError::GenericError,
                message: Box::new("lazy failure".to_string()).into(),
            }))
        } else {
            OptionalValue::None
        };
        unsafe { out.write(result) };
    }

    extern "C" fn scoped_free(state: NullableCvoid) {
        let state = unsafe { Box::from_raw(state.unwrap().as_ptr().cast::<LazyScope>()) };
        state
            .events
            .lock()
            .unwrap()
            .push(read_name(&state.borrowed));
    }

    extern "C" fn scoped_callback(
        context: NullableCvoid,
        bytes: KernelBytesSlice,
        scope: Handle<SharedFileNamers>,
        out: *mut EngineExecResult<CPlanResult>,
    ) {
        let context = unsafe { &*context.unwrap().as_ptr().cast::<ScopedContext>() };
        let bytes = unsafe { bytes.try_as_slice() }.unwrap();
        let proto = proto::Operation::decode(bytes).unwrap();
        let wire_ok = match proto.op {
            Some(proto::operation::Op::QueryPlan(plan)) => {
                match &plan.nodes[1].op.as_ref().unwrap().op {
                    Some(delta_kernel::plans::proto::plan::operator::Op::WriteParquetFiles(
                        writer,
                    )) => writer.file_namer.is_some(),
                    _ => false,
                }
            }
            _ => false,
        };
        context.wire_ok.store(wire_ok, Ordering::SeqCst);
        context.events.lock().unwrap().push(read_name(&scope));
        if context.retain {
            *context.retained.lock().unwrap() =
                Some(unsafe { clone_file_namers(scope.shallow_copy()) });
        }
        let result = match context.kind {
            ScopedResultKind::Failure => {
                unsafe {
                    out.write(EngineExecResult::Failure(EngineExecError {
                        etype: FFIKernelError::GenericError,
                        message: Box::new("execution failure".to_string()).into(),
                    }))
                };
                return;
            }
            ScopedResultKind::Uninit => return,
            ScopedResultKind::Unit => CPlanResult::Unit,
            ScopedResultKind::InvalidFooter => {
                let bytes = [255];
                let footer = unsafe { allocate_kernel_bytes(kernel_bytes_slice!(bytes)) };
                CPlanResult::ParquetFooter(CParquetFooter {
                    schema_proto: footer,
                })
            }
            kind => {
                let state = Box::new(LazyScope {
                    borrowed: scope,
                    events: context.events.clone(),
                    fail_next: context.fail_next,
                });
                let state = NonNull::new(Box::into_raw(state).cast());
                match kind {
                    ScopedResultKind::Data => CPlanResult::Data(CEngineDataIterator {
                        state,
                        next: scoped_next,
                        free: scoped_free,
                    }),
                    ScopedResultKind::FileMeta => CPlanResult::FileMeta(CFileMetaIterator {
                        state,
                        next: scoped_next,
                        free: scoped_free,
                    }),
                    ScopedResultKind::Bytes => CPlanResult::Bytes(CBytesIterator {
                        state,
                        next: scoped_next,
                        free: scoped_free,
                    }),
                    _ => unreachable!(),
                }
            }
        };
        unsafe { out.write(EngineExecResult::Success(result)) };
    }

    fn scoped_executor(context: &ScopedContext) -> Arc<dyn PlanExecutor> {
        let context = Some(NonNull::from(context).cast());
        let executor = unsafe {
            get_scoped_plan_executor(context, scoped_callback, FfiPlanExecutorCapabilities::Full)
        };
        unsafe { executor.into_inner() }
    }

    #[rstest]
    #[case::data(ScopedResultKind::Data)]
    #[case::file_meta(ScopedResultKind::FileMeta)]
    #[case::bytes(ScopedResultKind::Bytes)]
    fn scoped_bindings_survive_lazy_iteration_and_engine_cleanup(
        #[case] kind: ScopedResultKind,
        #[values(false, true)] fail_next: bool,
        #[values(false, true)] consume: bool,
    ) {
        // GIVEN: a scoped callback returning an engine-owned lazy iterator with a borrowed scope.
        let context = ScopedContext::new(kind, fail_next, false);
        let executor = scoped_executor(&context);
        let (op, weak) = writer_operation();

        // WHEN: execution returns and the executor is dropped before reading or dropping results.
        let mut result = executor.execute_op(op).unwrap();
        drop(executor);
        assert!(weak.upgrade().is_some());
        if consume {
            let next_failed = match &mut result {
                PlanResult::Data(iter) => iter.next().map(|item| item.is_err()),
                PlanResult::FileMeta(iter) => iter.next().map(|item| item.is_err()),
                PlanResult::Bytes(iter) => iter.next().map(|item| item.is_err()),
                _ => unreachable!(),
            };
            assert_eq!(next_failed, fail_next.then_some(true));
        }
        drop(result);

        // THEN: both lazy next and the engine free callback can evaluate, and cleanup releases it.
        assert!(context.wire_ok.load(Ordering::SeqCst));
        let expected = vec![Ok("live.parquet".to_string()); if consume { 3 } else { 2 }];
        assert_eq!(*context.events.lock().unwrap(), expected);
        assert!(weak.upgrade().is_none());
    }

    #[rstest]
    #[case::unit(ScopedResultKind::Unit, false)]
    #[case::failure(ScopedResultKind::Failure, true)]
    #[case::uninit(ScopedResultKind::Uninit, true)]
    #[case::invalid_footer(ScopedResultKind::InvalidFooter, true)]
    fn scoped_bindings_release_on_non_stream_results_and_errors(
        #[case] kind: ScopedResultKind,
        #[case] fails: bool,
    ) {
        // GIVEN: an operation whose callback returns without creating a lazy result iterator.
        let context = ScopedContext::new(kind, false, false);
        let executor = scoped_executor(&context);
        let (op, weak) = writer_operation();
        // WHEN: execution completes with the configured value or error.
        let result = executor.execute_op(op);
        // THEN: the borrowed scope works during execution and releases its namer afterward.
        assert_eq!(result.is_err(), fails);
        assert!(weak.upgrade().is_none());
        assert_eq!(
            *context.events.lock().unwrap(),
            vec![Ok("live.parquet".into())]
        );
    }

    #[test]
    fn engine_owned_file_namer_clone_survives_execution_and_is_freed_explicitly() {
        // GIVEN: an engine that explicitly retains a clone for asynchronous work.
        let context = ScopedContext::new(ScopedResultKind::Unit, false, true);
        let executor = scoped_executor(&context);
        let (op, weak) = writer_operation();
        executor.execute_op(op).unwrap().into_unit().unwrap();
        drop(executor);

        // WHEN: the task uses its owned handle after execution and then releases it.
        let retained = context.retained.lock().unwrap().take().unwrap();
        assert_eq!(read_name(&retained).unwrap(), "live.parquet");
        unsafe { free_file_namers(retained) };

        // THEN: the callback state is released when its last owner is freed.
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn bytes_only_executor_rejects_file_namers_before_upcall() {
        extern "C" fn seen(
            context: NullableCvoid,
            _bytes: KernelBytesSlice,
            out: *mut EngineExecResult<CPlanResult>,
        ) {
            unsafe { &*context.unwrap().as_ptr().cast::<AtomicBool>() }
                .store(true, Ordering::SeqCst);
            unsafe { out.write(EngineExecResult::Success(CPlanResult::Unit)) };
        }
        // GIVEN: a bytes-only callback that records whether Kernel invokes it.
        let called = AtomicBool::new(false);
        let executor = unsafe {
            get_plan_executor(
                Some(NonNull::from(&called).cast()),
                seen,
                FfiPlanExecutorCapabilities::Full,
            )
        };
        let executor: Arc<dyn PlanExecutor> = unsafe { executor.into_inner() };
        let (op, weak) = writer_operation();
        // WHEN: an operation requires a filename callback that this interface cannot expose.
        let error = executor.execute_op(op).err().unwrap();
        // THEN: rejection precedes the upcall and releases the unused naming state.
        assert!(error.to_string().contains("scoped"));
        assert!(!called.load(Ordering::SeqCst));
        assert!(weak.upgrade().is_none());
    }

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

    /// A callback that writes an `EngineExecResult::Failure` must surface as the matching kernel
    /// error, preserving the engine-supplied message.
    #[test]
    fn execute_op_surfaces_engine_failure() {
        extern "C" fn fail_execute_op(
            _context: NullableCvoid,
            _plan_proto: KernelBytesSlice,
            out: *mut EngineExecResult<CPlanResult>,
        ) {
            // Mirror the engine downcalling `allocate_kernel_string` to build the message handle.
            let message: Handle<ExclusiveRustString> = Box::new("kaboom".to_string()).into();
            let err = EngineExecError {
                etype: FFIKernelError::UnsupportedError,
                message,
            };
            unsafe { out.write(EngineExecResult::Failure(err)) };
        }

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

    /// A callback that returns without writing the out pointer must surface as an internal error
    #[test]
    fn execute_op_surfaces_uninitialized_out() {
        extern "C" fn noop_execute_op(
            _context: NullableCvoid,
            _plan_proto: KernelBytesSlice,
            _out: *mut EngineExecResult<CPlanResult>,
        ) {
        }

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

    #[test]
    fn execute_op_data_variant() {
        extern "C" fn empty_data_next(
            _state: NullableCvoid,
            out: *mut OptionalValue<EngineExecResult<Handle<ExclusiveEngineData>>>,
        ) {
            unsafe { out.write(OptionalValue::None) };
        }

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
