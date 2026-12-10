use std::ffi::c_void;
use std::panic::panic_any;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use delta_kernel::committer::{CommitMetadata, CommitResponse, Committer, PublishMetadata};
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::{Engine, KernelError, KernelResult, KernelResultIterator};
use delta_kernel_ffi_macros::catch_panics;
use rstest::rstest;
use test_utils::{TestAction, actions_to_string};

use super::catch_panic;
use crate::engine_funcs::{FileReadResultIterator, free_read_result_iter, read_result_next};
use crate::error::allocation::{DeltaErrorInfo, KernelErrorInfo};
use crate::error::{ErrorAllocators, ExternResult, FFIKernelError, IntoExternResult};
use crate::ffi_test_utils::{
    TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains as assert_error,
    error_only_engine_handle, ok_or_panic, recover_error, setup_snapshot,
};
use crate::handle::Handle;
use crate::transaction::{
    KernelUpdateTableOperation, MutableCommitter, new_update_table_txn_builder,
    update_table_txn_builder_build_with_committer, update_table_txn_commit,
};
use crate::{
    ExclusiveEngineData, NullableCvoid, free_engine, free_engine_data, free_snapshot,
    get_snapshot_builder, kernel_string_slice, snapshot_builder_build,
};

struct PanicOnDrop;

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic_any(Self);
    }
}

#[rstest]
#[case::literal(|| panic!("literal panic"), "literal panic")]
#[case::owned(|| panic_any("owned panic".to_owned()), "owned panic")]
#[case::opaque(|| panic_any(42_u32), "non-string panic payload")]
#[case::capacity(|| drop(Vec::<u8>::with_capacity(usize::MAX)), "capacity overflow")]
#[case::panicking_drop(|| panic_any(PanicOnDrop), "non-string panic payload")]
fn contains_panics(#[case] panic: fn(), #[case] expected: &str) {
    let allocation = Arc::new(());
    let weak = Arc::downgrade(&allocation);
    let line = line!() + 1;
    let result = catch_panic::<(), KernelError>(|| {
        let _allocation = allocation;
        panic();
        Ok(())
    });
    assert!(weak.upgrade().is_none());
    let result = unsafe { result.into_extern_result(&TEST_ERROR_ALLOCATORS) };
    let ExternResult::Err(error) = result else {
        panic!("expected panic error");
    };
    let error = unsafe { recover_error(error) };
    assert_eq!(error.etype, FFIKernelError::InternalError);
    assert!(error.message.contains(&format!("{}:{line}:", file!())));
    assert!(error.message.contains(expected));
    assert_eq!(catch_panic::<_, KernelError>(|| Ok(42)).unwrap(), 42);
}

#[rstest]
#[case::success(Ok(42))]
#[case::ordinary_error(Err(KernelError::MissingVersion(7)))]
fn preserves_results(#[case] input: KernelResult<usize>) {
    let expected = input.as_ref().copied().map_err(ToString::to_string);
    let result = catch_panic(|| input);
    let result = unsafe { result.into_extern_result(&TEST_ERROR_ALLOCATORS) };
    match expected {
        Ok(value) => assert_eq!(ok_or_panic(result), value),
        Err(message) => assert_error(result, FFIKernelError::MissingVersionError, &message),
    }
}

#[catch_panics]
fn rust_macro_result(outcome: u8) -> KernelResult<usize> {
    match outcome {
        0 => Ok(42),
        1 => Err(KernelError::MissingVersion(7)),
        _ => panic!("Rust macro panic"),
    }
}

#[test]
fn rust_macro_preserves_results_and_catches_panics() {
    assert_eq!(rust_macro_result(0).unwrap(), 42);
    assert!(matches!(
        rust_macro_result(1),
        Err(KernelError::MissingVersion(7))
    ));
    let Err(KernelError::InternalError(message)) = rust_macro_result(2) else {
        panic!("expected an internal error");
    };
    assert!(message.contains("Rust macro panic"));
}

#[test]
fn rust_macro_catches_drop_inside_the_body() {
    #[catch_panics]
    fn operation(guard: PanicOnDrop) -> KernelResult<()> {
        let _guard = guard;
        Ok(())
    }

    assert!(matches!(
        operation(PanicOnDrop),
        Err(KernelError::InternalError(_))
    ));
}

#[test]
fn rust_macro_does_not_catch_unused_parameter_drop() {
    #[catch_panics]
    fn operation(_guard: PanicOnDrop) -> KernelResult<()> {
        Ok(())
    }

    let result = catch_panic::<_, KernelError>(|| Ok(operation(PanicOnDrop)));
    assert!(matches!(result, Err(KernelError::InternalError(_))));
}

type MacroEvents = Vec<&'static str>;

unsafe fn acquire_allocator(
    table: *mut ErrorAllocators,
    events: *mut c_void,
) -> *const ErrorAllocators {
    unsafe { (*events.cast::<MacroEvents>()).push("acquire") };
    table.cast_const()
}

unsafe extern "C" fn track_kernel_allocation(
    context: *mut c_void,
    info: *const KernelErrorInfo,
) -> *mut c_void {
    unsafe { (*context.cast::<MacroEvents>()).push("allocate kernel error") };
    unsafe { (TEST_ERROR_ALLOCATORS.allocate_kernel_error)(context, info) }
}

unsafe extern "C" fn track_delta_allocation(
    context: *mut c_void,
    info: *const DeltaErrorInfo,
) -> *mut c_void {
    unsafe { (*context.cast::<MacroEvents>()).push("allocate delta error") };
    unsafe { (TEST_ERROR_ALLOCATORS.allocate_delta_error)(context, info) }
}

const EXPORT_LINE: u32 = line!() + 3;

#[catch_panics(error_allocator = unsafe { acquire_allocator(table, events) })]
unsafe extern "C" fn macro_result(
    outcome: u8,
    table: *mut ErrorAllocators,
    events: *mut c_void,
) -> ExternResult<usize> {
    unsafe {
        (*events.cast::<MacroEvents>()).push("body");
        table.write(ErrorAllocators {
            context: events,
            allocate_kernel_error: track_kernel_allocation,
            allocate_delta_error: track_delta_allocation,
        });
    }
    match outcome {
        0 => Ok(42),
        1 => Err(KernelError::MissingVersion(7).into()),
        2 => Err(delta_kernel::Error::from(
            delta_kernel::DeltaError::for_test(
                delta_kernel::DeltaErrorCondition::DeltaVersionsNotContiguous,
                &["10,12", "10", "12", "12"],
                None,
            )
            .unwrap(),
        )),
        _ => panic!("macro panic"),
    }
}

#[rstest]
#[case::success(0, &["acquire", "body"])]
#[case::kernel_error(1, &["acquire", "body", "allocate kernel error"])]
#[case::delta_error(2, &["acquire", "body", "allocate delta error"])]
#[case::panic(3, &["acquire", "body", "allocate kernel error"])]
fn macro_resolves_allocator_after_body_and_preserves_error_channels(
    #[case] outcome: u8,
    #[case] expected_events: &[&str],
) {
    let mut events = MacroEvents::new();
    let mut table = TEST_ERROR_ALLOCATORS;
    let result = unsafe { macro_result(outcome, &raw mut table, (&raw mut events).cast()) };
    assert_eq!(events, expected_events);
    if outcome == 0 {
        assert_eq!(ok_or_panic(result), 42);
        return;
    }
    let ExternResult::Err(error) = result else {
        panic!("expected error");
    };
    let error = unsafe { recover_error(error) };
    match outcome {
        1 => assert_eq!(error.etype, FFIKernelError::MissingVersionError),
        2 => assert_eq!(
            error.condition.as_deref(),
            Some("DELTA_VERSIONS_NOT_CONTIGUOUS")
        ),
        _ => {
            assert_eq!(error.etype, FFIKernelError::InternalError);
            assert!(
                error
                    .message
                    .contains(&format!("{}:{EXPORT_LINE}:", file!())),
                "{}",
                error.message
            );
            assert!(error.message.contains("macro panic"));
        }
    }
}

#[test]
fn snapshot_builder_keeps_allocator_alive_during_unwind() {
    let root = "memory:///";
    let engine = error_only_engine_handle();
    let weak = Arc::downgrade(&unsafe { engine.clone_as_arc() });
    let builder = ok_or_panic(unsafe {
        get_snapshot_builder(kernel_string_slice!(root), engine.shallow_copy())
    });
    unsafe { free_engine(engine) };
    assert_eq!(weak.strong_count(), 1);
    let result = unsafe { snapshot_builder_build(builder) };
    assert!(weak.upgrade().is_none());
    assert_error(
        result,
        FFIKernelError::InternalError,
        "error-only test engine",
    );
}

#[test]
fn read_result_next_retires_iterator_after_panic_but_not_after_error() {
    extern "C" fn visit(context: NullableCvoid, data: Handle<ExclusiveEngineData>) {
        if let Some(mut count) = context.map(NonNull::cast::<usize>) {
            unsafe { *count.as_mut() += 1 };
        }
        unsafe { free_engine_data(data) };
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let iterator_calls = calls.clone();
    let data = Box::new(std::iter::from_fn(move || {
        match iterator_calls.fetch_add(1, Ordering::Relaxed) {
            0 => Some(Err(KernelError::MissingVersion(7))),
            1 => panic!("iterator panicked after advancing"),
            _ => None,
        }
    }));
    let engine = error_only_engine_handle();
    let iterator = FileReadResultIterator::into_handle(data, unsafe { engine.into_inner() });
    let mut visits = 0_usize;
    let context = Some(NonNull::from(&mut visits).cast());
    let first = unsafe { read_result_next(iterator.shallow_copy(), context, visit) };
    let second = unsafe { read_result_next(iterator.shallow_copy(), context, visit) };
    let third = unsafe { read_result_next(iterator.shallow_copy(), context, visit) };
    unsafe { free_read_result_iter(iterator) };

    assert_error(first, FFIKernelError::MissingVersionError, "7");
    assert_error(
        second,
        FFIKernelError::InternalError,
        "iterator panicked after advancing",
    );
    assert_error(third, FFIKernelError::InternalError, "iterator is retired");
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(visits, 0);
}

struct PanicCommitter(Arc<AtomicUsize>);

impl Committer for PanicCommitter {
    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        _commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        panic!("commit fixture panic")
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        unreachable!()
    }
}

impl Drop for PanicCommitter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn commit_panic_drops_consumed_transaction() {
    let actions = vec![
        TestAction::Metadata,
        TestAction::Add("part-1.parquet".into()),
    ];
    let (engine, snapshot) = setup_snapshot(actions_to_string(actions)).await.unwrap();
    let engine_info = "panic-test/1.0";
    let builder = ok_or_panic(unsafe {
        new_update_table_txn_builder(
            snapshot.shallow_copy(),
            KernelUpdateTableOperation::Write,
            kernel_string_slice!(engine_info),
            true,
            engine.shallow_copy(),
        )
    });
    let drops = Arc::new(AtomicUsize::new(0));
    let committer: Box<dyn Committer> = Box::new(PanicCommitter(drops.clone()));
    let committer: Handle<MutableCommitter> = committer.into();
    let txn = ok_or_panic(unsafe {
        update_table_txn_builder_build_with_committer(builder, engine.shallow_copy(), committer)
    });
    assert_eq!(drops.load(Ordering::Relaxed), 0);

    let result = unsafe { update_table_txn_commit(txn, engine.shallow_copy()) };
    unsafe {
        free_snapshot(snapshot);
        free_engine(engine);
    }
    assert_error(
        result,
        FFIKernelError::InternalError,
        "commit fixture panic",
    );
    assert_eq!(drops.load(Ordering::Relaxed), 1);
}

#[cfg(feature = "declarative-plans")]
mod plan_based {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use delta_kernel::Engine;
    use delta_kernel::engine::plans::PlanBasedEngine;
    use delta_kernel::engine::sync::plan::SyncPlanExecutor;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::plans::proto::operation as proto;
    use prost::Message;
    use rstest::rstest;
    use test_utils::{TestAction, actions_to_string, add_commit};

    use crate::error::{AllocateError, FFIKernelError};
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains as assert_error, ok_or_panic,
    };
    use crate::handle::Handle;
    use crate::scan::{
        free_scan, scan_builder, scan_builder_build, scan_declarative_metadata_plan,
    };
    use crate::transaction::{
        KernelUpdateTableOperation, free_update_table_txn, new_update_table_txn_builder,
        update_table_txn_builder_build,
    };
    use crate::{
        ExternEngine, OptionalValue, SharedExternEngine, free_engine, free_snapshot,
        get_snapshot_builder, kernel_string_slice, snapshot_builder_build,
    };

    struct PanicOnceEngine {
        inner: Arc<dyn Engine>,
        fail_next: AtomicBool,
    }

    impl ExternEngine for PanicOnceEngine {
        fn engine(&self) -> Arc<dyn Engine> {
            assert!(!self.fail_next.swap(false, Ordering::SeqCst));
            self.inner.clone()
        }

        fn error_allocator(&self) -> &dyn AllocateError {
            &TEST_ERROR_ALLOCATORS
        }
    }

    #[rstest]
    #[case::snapshot(0, "builder.rs:")]
    #[case::scan_plan(1, "scan.rs:")]
    #[case::transaction_build(2, "update_table.rs:")]
    #[tokio::test]
    async fn planning_succeeds_after_panic(#[case] panic_stage: u8, #[case] expected: &str) {
        let store = Arc::new(InMemory::new());
        let root = "memory:///";
        let actions = vec![
            TestAction::Metadata,
            TestAction::Add("part-1.parquet".into()),
        ];
        let commit = actions_to_string(actions);
        add_commit(root, store.as_ref(), 0, commit).await.unwrap();
        let external = Arc::new(PanicOnceEngine {
            inner: Arc::new(PlanBasedEngine::new(
                None,
                Arc::new(SyncPlanExecutor::new(Some(store))),
            )),
            fail_next: AtomicBool::new(panic_stage == 0),
        });
        let engine: Handle<SharedExternEngine> = (external.clone() as Arc<dyn ExternEngine>).into();
        let baseline = Arc::strong_count(&external);
        let build = || unsafe {
            snapshot_builder_build(ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(root),
                engine.shallow_copy(),
            )))
        };
        if panic_stage == 0 {
            assert_error(build(), FFIKernelError::InternalError, expected);
        }
        let snapshot = ok_or_panic(build());
        assert_eq!(Arc::strong_count(&external), baseline);
        assert_eq!(unsafe { snapshot.as_ref() }.version(), 0);
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let scan = ok_or_panic(unsafe { scan_builder_build(builder, engine.shallow_copy()) });
        let plan = || unsafe {
            scan_declarative_metadata_plan(scan.shallow_copy(), engine.shallow_copy())
        };
        if panic_stage == 1 {
            external.fail_next.store(true, Ordering::SeqCst);
            assert_error(plan(), FFIKernelError::InternalError, expected);
        }
        let OptionalValue::Some(bytes) = ok_or_panic(plan()) else {
            panic!("expected plan");
        };
        let bytes = unsafe { bytes.into_vec() };
        let op = proto::Operation::decode(bytes.as_slice()).unwrap();
        assert!(matches!(op.op, Some(proto::operation::Op::QueryPlan(_))));
        if panic_stage == 2 {
            let engine_info = "panic-test/1.0";
            let transaction = || unsafe {
                let builder = ok_or_panic(new_update_table_txn_builder(
                    snapshot.shallow_copy(),
                    KernelUpdateTableOperation::Write,
                    kernel_string_slice!(engine_info),
                    true,
                    engine.shallow_copy(),
                ));
                update_table_txn_builder_build(builder, engine.shallow_copy())
            };
            external.fail_next.store(true, Ordering::SeqCst);
            assert_error(transaction(), FFIKernelError::InternalError, expected);
            unsafe { free_update_table_txn(ok_or_panic(transaction())) };
        }
        unsafe {
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
        assert_eq!(Arc::strong_count(&external), 1);
    }
}
