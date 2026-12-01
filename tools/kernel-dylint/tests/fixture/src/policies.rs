use std::any::Any;

use delta_kernel::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use delta_kernel::{EngineData, KernelResult};
use tokio::runtime::Handle;
use tokio::task::{JoinHandle, spawn as launch};

type Task = JoinHandle<u32>;
type Batch = ArrowEngineData;

fn wrapped_task() -> Task {
    launch(async { 7 })
}

fn unused_handles(runtime: &Handle) {
    let _task = launch(async { 7 }); // expect: kernel_unused_task_handle
    let _unit_task = launch(async {}); // expect: kernel_unused_task_handle
    let _wrapped = wrapped_task(); // expect: kernel_unused_task_handle
    let _method = runtime.spawn(async { 7 }); // expect: kernel_unused_task_handle
    let _block = { launch(async { 7 }) }; // expect: kernel_unused_task_handle
    let mut _mutable = wrapped_task(); // expect: kernel_unused_task_handle
}

async fn used_handles() -> Task {
    let _awaited = wrapped_task();
    let _ = _awaited.await;
    let _dropped = wrapped_task();
    drop(_dropped);
    let _captured = wrapped_task();
    let _closure = move || drop(_captured);
    let _async_captured = wrapped_task();
    let _future = async move { _async_captured.await };
    let _stored = wrapped_task();
    let _tasks = vec![_stored];
    let _passed = wrapped_task();
    accept(_passed);
    let _returned = wrapped_task();
    _returned
}

fn accept(_: Task) {}

fn shadowing_does_not_use_the_handle() {
    let _task = wrapped_task(); // expect: kernel_unused_task_handle
    let _task = 4;
    let _ = _task;
}

fn binding_move_is_a_use() {
    let _original = wrapped_task();
    let _unobserved = _original; // expect: kernel_unused_task_handle
}

#[cfg_attr(
    dylint_lib = "kernel_dylint",
    allow(
        kernel_unused_task_handle,
        reason = "This fixture checks intentional task-handle suppression"
    )
)]
fn intentional_detach() {
    let _background = wrapped_task();
}

mod lookalikes {
    pub struct JoinHandle;

    pub fn spawn() -> JoinHandle {
        JoinHandle
    }
}

fn unrelated_task() {
    let _task = lookalikes::spawn();
}

#[allow(unused_must_use, clippy::let_underscore_future)]
fn stock_owned_cases() {
    let _ = wrapped_task();
    wrapped_task();
}

fn convert_owned(data: Box<dyn EngineData>) -> KernelResult<Box<Batch>> {
    ArrowEngineData::try_from_engine_data(data) // expect: kernel_engine_data_opacity
}

fn conversion_alias(data: Box<dyn EngineData>) -> KernelResult<Box<Batch>> {
    Batch::try_from_engine_data(data) // expect: kernel_engine_data_opacity
}

fn convert_extension(data: Box<dyn EngineData>) {
    let _batch = data.try_into_record_batch(); // expect: kernel_engine_data_opacity
}

fn convert_extension_ufcs(data: Box<dyn EngineData>) {
    let _batch = EngineDataArrowExt::try_into_record_batch(data); // expect: kernel_engine_data_opacity
}

fn concrete_downcasts(data: &mut dyn Any, owned: Box<dyn Any>) {
    let _shared = data.downcast_ref::<Batch>(); // expect: kernel_engine_data_opacity
    let _mutable = data.downcast_mut::<Batch>(); // expect: kernel_engine_data_opacity
    let _owned = owned.downcast::<Batch>(); // expect: kernel_engine_data_opacity
}

fn ordinary_any(data: &dyn Any) {
    let _string = data.downcast_ref::<String>();
}

struct DifferentData;

impl DifferentData {
    fn try_from_engine_data(_: Box<dyn EngineData>) -> Self {
        Self
    }

    fn try_into_record_batch(self) {}
}

fn unrelated_conversion(data: Box<dyn EngineData>) {
    let other = DifferentData::try_from_engine_data(data);
    other.try_into_record_batch();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_helper(data: Box<dyn EngineData>) {
        let _batch = Batch::try_from_engine_data(data);
    }
}

#[test]
fn standalone_test_with_conversion_in_closure() {
    let _convert = |data| Batch::try_from_engine_data(data);
}

#[cfg(test)]
mod row_setup_helpers {
    use super::*;

    fn helper(data: Box<dyn EngineData>) {
        let _batch = Batch::try_from_engine_data(data);
    }
}

#[cfg(all(test, target_pointer_width = "64"))]
mod compound_test_scope {
    use super::*;

    fn helper(data: Box<dyn EngineData>) {
        let _batch = Batch::try_from_engine_data(data);
    }
}

#[cfg(any(test, target_pointer_width = "64"))]
mod production_capable_scope {
    use super::*;

    fn helper(data: Box<dyn EngineData>) {
        let _batch = Batch::try_from_engine_data(data); // expect: kernel_engine_data_opacity
    }
}

#[cfg(not(not(test)))]
mod negated_test_scope {
    use super::*;

    fn helper(data: Box<dyn EngineData>) {
        let _batch = Batch::try_from_engine_data(data);
    }
}

#[cfg(not(any(not(test), target_pointer_width = "32")))]
mod nested_negated_test_scope {
    use super::*;

    fn helper(data: Box<dyn EngineData>) {
        let _batch = Batch::try_from_engine_data(data);
    }
}

#[cfg(not(all(test, target_pointer_width = "32")))]
mod negated_production_capable_scope {
    use super::*;

    fn helper(data: Box<dyn EngineData>) {
        let _batch = Batch::try_from_engine_data(data); // expect: kernel_engine_data_opacity
    }
}
