//! Kernel's connector request vocabulary and the workflow types specialized to it.
//!
//! Kernel operations surface connector work as [`Request`](crate::coroutine::kernel::Request)s.
//! Each variant carries an operation payload from
//! [`request`](crate::coroutine::kernel::request) and the [`Reply`] that completes it, nested in a
//! [`PageRequest`]. The aliases in this module fix the generic [`Workflow`] to this vocabulary;
//! the [parent module] explains how to drive it.
//!
//! [`Reply`]: crate::coroutine::Reply
//! [`PageRequest`]: crate::coroutine::PageRequest
//! [`Workflow`]: crate::coroutine::Workflow
//! [parent module]: crate::coroutine

use delta_kernel_derive::internal_api;

#[internal_api]
#[cfg_attr(not(feature = "internal-api"), expect(unused_imports))]
pub(crate) use self::channel::{Channel, ChannelExt, static_workflow};
#[cfg(feature = "declarative-plans")]
#[internal_api]
pub(crate) use self::engine::drive_with_plan_executor;
pub use self::request::{PlanRequest, Request};
use crate::KernelError;
#[cfg(feature = "declarative-plans")]
use crate::KernelResult;
#[cfg(feature = "declarative-plans")]
use crate::expressions::TryFromStructRows;
#[cfg(feature = "declarative-plans")]
use crate::expressions::struct_rows::decode_batch;
#[cfg(feature = "declarative-plans")]
use crate::plans::{Operation, Plan, validate_result_schema};

#[cfg(feature = "internal-api")]
pub mod channel;
#[cfg(not(feature = "internal-api"))]
#[allow(unreachable_pub)]
pub(crate) mod channel;
pub(crate) mod engine;
pub mod request;

/// Kernel workflow that may borrow captured state.
///
/// `E` is the terminal error type: the top-level [`Error`](crate::Error) for an operation that can
/// fail with a [`DeltaError`](crate::DeltaError), and [`KernelError`] otherwise.
pub type Workflow<'a, O, E = KernelError> = super::Workflow<'a, Request, O, E>;

/// Kernel workflow that owns all captured state.
///
/// `E` is the terminal error type: the top-level [`Error`](crate::Error) for an operation that can
/// fail with a [`DeltaError`](crate::DeltaError), and [`KernelError`] otherwise.
pub type StaticWorkflow<O, E = KernelError> = super::StaticWorkflow<Request, O, E>;

/// Request or completion from a Kernel [`Workflow`].
pub type WorkflowStep<O> = super::WorkflowStep<Request, O>;

#[cfg(feature = "declarative-plans")]
pub(crate) async fn execute_query_plan_into<T: TryFromStructRows>(
    channel: &Channel,
    plan: Plan,
) -> KernelResult<T> {
    validate_result_schema::<T>(&plan)?;
    let mut next = Some(channel.prepare_paged(Operation::QueryPlan(plan)).await?);
    let mut state = T::new_state();
    while let Some(cursor) = next {
        let page = channel.next_page(cursor).await?;
        for batch in page.data {
            decode_batch::<T>(&mut state, batch?.as_ref())?;
        }
        next = page.next;
    }
    T::finish(state)
}

#[cfg(all(test, feature = "declarative-plans"))]
mod tests;
