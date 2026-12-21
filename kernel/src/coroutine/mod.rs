//! Stackless coroutines for connector-driven execution of kernel protocol logic.
//!
//! Kernel runs pure protocol logic and delegates all I/O and computation to the connector. A
//! connector owns a [`Workflow`] (or [`Coroutine`]) and drives it step by step:
#![doc = include_str!("doc/workflow-cycle.drawio.svg")]
//!
//! When kernel needs connector work, it posts a typed [`Request`](kernel::Request) through the
//! operation's [`Channel`] and suspends. Advancing the workflow with [`Workflow::advance`] or
//! [`Workflow::try_advance`] returns [`WorkflowStep::Request`], carrying the request payload and a
//! single-use [`Reply`] handle. The connector executes the request however it chooses, sends the
//! result back with [`Reply::send`], and advances the workflow again. When the operation finishes,
//! advancing returns [`WorkflowStep::Done`] with the final output.
//!
//! Under the hood, kernel protocol operations are ordinary, runtime-neutral async Rust futures
//! paired with a typed request [`Channel`]. Futures let kernel suspend, and the channel avoids
//! control inversion: instead of kernel invoking connector-implemented callbacks (sync or async),
//! requests surface to the connector as intermediate outputs when it advancing the coroutine. Only
//! the connector's driver decides when to poll kernel again.
//!
//! This module provides two coroutine types, both of which may issue zero or more requests. A
//! [`Coroutine`] interleaves requests with a stream of yielded items before completing with a final
//! output (often but not always `()`). A [`Workflow`] is a specialized coroutine that never yields
//! and completes with one final output (usually not `()`).
//!
//! # Driver policies
//!
//! Because the channel surfaces every connector operation, the driver may handle requests
//! synchronously, await them one at a time, schedule them concurrently, or move them across a
//! process or machine boundary for remote execution.
//!
//! A synchronous driver handles each request, sends its reply, and calls [`Workflow::try_advance`]
//! or [`Coroutine::try_advance`] again. The connector sees only steps and replies, and no async
//! runtime is required. If no step is immediately available, `try_advance` returns
//! [`KernelError::WouldBlock`].
//!
//! An async driver awaits [`Workflow::advance`] or [`Coroutine::advance`], which returns
//! [`Poll::Pending`] while waiting on outstanding requests and wakes when a reply is sent or
//! dropped. The driver may await each request before advancing again, or schedule requests
//! concurrently and immediately await another step. In both cases the connector's executor polls
//! kernel's futures and the connector remains responsible for scheduling and executing every
//! request.
//!
//! # Driving operations
//!
//! A workflow driver waits for [`WorkflowStep::Request`] or [`WorkflowStep::Done`].
//! [`drive_workflow!`] expands a one-request-at-a-time loop around [`Workflow::try_advance`].
//! [`drive_workflow_async!`] does the same with [`Workflow::advance`], expanding the handler in
//! the caller's async context.
//!
//! A coroutine driver also handles [`CoroutineStep::Yield`]. The driver consumes yielded items
//! separately from requests and uses [`CoroutineStep::Done`] to recover the final output.
//!
//! # Serve a Kernel workflow
//!
//! A declarative filesystem commit produces paged query requests. On [`PageRequest::Prepare`],
//! this driver starts the query and stores its state in a cursor. Each [`PageRequest::Next`]
//! pulls one batch and returns the updated cursor. When the query runs out of batches, the driver
//! sends an empty page without a cursor.
//!
//! With `declarative-plans` enabled, create a workflow with
//! `FileSystemCommitter::commit_declarative_workflow` and pass it to `run`. Implement `start_query`
//! and `next_batch` with your connector's query engine.
//!
//! ```no_run
//! use delta_kernel::{EngineData, KernelResult};
//! use delta_kernel::coroutine::kernel::request::PlanOperation;
//! use delta_kernel::coroutine::kernel::{PlanRequest, Request, Workflow};
//! use delta_kernel::coroutine::{Cursor, Page, PageRequest, drive_workflow_async};
//!
//! type Batch = KernelResult<Box<dyn EngineData>>;
//!
//! struct Query; // Replace with the connector's query state.
//!
//! async fn start_query(_operation: PlanOperation) -> KernelResult<Query> {
//!     todo!("start a query without fetching its first batch")
//! }
//!
//! async fn next_batch(_query: &mut Query) -> Option<Batch> {
//!     todo!("pull the next result batch")
//! }
//!
//! async fn run<O>(workflow: Workflow<'_, O>) -> KernelResult<O> {
//!     Ok(drive_workflow_async!(workflow, |request| match request {
//!         Request::ExecutePlan(PlanRequest::Query(query)) => match query {
//!             PageRequest::Prepare(operation, reply) => {
//!                 reply.send(start_query(operation).await.map(Cursor::new));
//!             }
//!             PageRequest::Next(cursor, reply) => {
//!                 let result = match cursor.into_inner::<Query>() {
//!                     Ok(mut query) => Ok(match next_batch(&mut query).await {
//!                         Some(batch) => Page::new(vec![batch], Some(Cursor::new(query))),
//!                         None => Page::new(Vec::new(), None),
//!                     }),
//!                     Err(error) => Err(error),
//!                 };
//!                 reply.send(result);
//!             }
//!         },
//!     }))
//! }
//! ```
//!
//! # Pagination
//!
//! Operations that may produce large or unbounded results, such as query output, use
//! a paginated request model. Kernel consumes a logical stream of results while the connector
//! controls in-flight memory and can terminate the operation if resource limits are hit.
//!
//! Paged operations have two phases:
//!
//! - [`PageRequest::Prepare`] initializes an operation and returns a [`Cursor`] without producing a
//!   first page. This lets the connector begin work in the background while waiting for the first
//!   [`PageRequest::Next`] from kernel.
//! - [`PageRequest::Next`] consumes a cursor and returns the next [`Page`] of output, with
//!   `Some(cursor)` when more pages remain.
//!
//! [`PageRequest::Next`] returns a [`Page`]: payload plus an optional [`Cursor`]. `None` ends
//! pagination; an empty page with a live cursor does not. Connectors choose page boundaries and
//! cursor representation; cursor payloads are opaque to kernel, forwarded blindly back to the
//! connector with each continuation request (or dropped if kernel abandoned the operation).
//!
//! # Error handling
//!
//! Replying with `Err` delivers a connector failure to the suspended kernel await point. Dropping
//! an unused [`Reply`] rejects the request, delivering [`KernelError::RequestRejected`].
//!
//! A reply refers weakly to the suspended future waiting for it, so outstanding replies do not keep
//! a coroutine alive. To cancel an operation, stop dispatching requests and drop the workflow or
//! coroutine: all queued offers expire, and any later reply to an already-delivered request is
//! silently discarded. This does not undo work the connector already performed. Likewise, if kernel
//! drops an in-flight request (for example, when a racing branch finishes first), any later reply
//! is silently discarded.
//!
//! Requests, generators, and coroutines fail with [`KernelError`]. A workflow ends in a terminal
//! error type `E`, which defaults to [`KernelError`], and its drivers return `E`. An operation that
//! can fail with a [`DeltaError`](crate::DeltaError) chooses the top-level [`Error`](crate::Error)
//! instead, so that the driver's caller receives the `DeltaError`. `?` in the workflow body
//! converts each request failure into [`Error::Kernel`](crate::Error::Kernel). Workflow mechanics
//! and drivers convert their own failures, such as [`KernelError::WouldBlock`], the same way.
//!
//! Attempting to advance a coroutine or workflow after its terminal step is a logic error.

// `internal_api` generates separate macro re-exports that do not inherit item lint attributes.
#![cfg_attr(not(any(feature = "internal-api", test)), expect(unused_imports))]

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use delta_kernel_derive::{internal_api, pub_macro};

use crate::{KernelError, KernelResult};

/// Independently driven operation that may request connector work before producing a final output.
///
/// The workflow owns its request channel. [`Self::advance`] and [`Self::try_advance`] return each
/// request as [`WorkflowStep::Request`] and successful completion as [`WorkflowStep::Done`]. The
/// `'a` lifetime covers any state borrowed by the operation; [`StaticWorkflow`] owns all captured
/// state. `E` is the terminal error type: the top-level [`Error`](crate::Error) for an operation
/// that can fail with a [`DeltaError`](crate::DeltaError), and [`KernelError`] otherwise.
pub struct Workflow<'a, P: Send + 'static, O, E = KernelError> {
    body: Option<WorkflowFuture<'a, O, E>>,
    requests: Arc<Channel<P>>,
}

/// Type-erased future that runs a workflow body.
type WorkflowFuture<'a, O, E> = Pin<Box<dyn Future<Output = KernelResult<O, E>> + Send + 'a>>;

/// A workflow that owns all captured state.
///
/// `E` is the terminal error type: the top-level [`Error`](crate::Error) for an operation that can
/// fail with a [`DeltaError`](crate::DeltaError), and [`KernelError`] otherwise.
pub type StaticWorkflow<P, O, E = KernelError> = Workflow<'static, P, O, E>;

/// Request or completion produced by advancing a [`Workflow`].
// The request variant is the common case, and boxing `P` would add an allocation to every request.
#[allow(clippy::large_enum_variant)]
pub enum WorkflowStep<P, O> {
    /// Connector work offered by the workflow.
    Request(P),
    /// Terminal output.
    Done(O),
}

impl<P: Send + 'static, O, E: From<KernelError>> Workflow<'_, P, O, E> {
    /// Tries to advance to the next request or completion without waiting.
    ///
    /// Polls the workflow once and returns with [`KernelError::WouldBlock`] if no next step is
    /// immediately available. If the workflow is waiting for a reply, send or drop that reply
    /// before calling this method again.
    ///
    /// Calling this method after receiving [`WorkflowStep::Done`] is a logic error.
    pub fn try_advance(&mut self) -> KernelResult<WorkflowStep<P, O>, E> {
        match self.poll_step(&mut noop_context()) {
            Poll::Ready(step) => step,
            Poll::Pending => Err(E::from(KernelError::WouldBlock)),
        }
    }

    /// Advances to the next request or completion, waiting asynchronously if the workflow is
    /// blocked on one or more outstanding [`WorkflowStep::Request`]. Invoke the requests'
    /// [`Reply::send`] (or drop them) to unblock the workflow.
    ///
    /// Calling this method after receiving [`WorkflowStep::Done`] is a logic error.
    pub async fn advance(&mut self) -> KernelResult<WorkflowStep<P, O>, E> {
        poll_fn(|context| self.poll_step(context)).await
    }

    fn poll_step(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<KernelResult<WorkflowStep<P, O>, E>> {
        let Some(body) = self.body.as_mut() else {
            return Poll::Ready(Err(E::from(KernelError::internal_error(
                "workflow advanced after completion",
            ))));
        };
        // Reconcile ready replies before accepting queued offers. A request becomes visible to the
        // connector only when accepted, so polling first lets completed race branches cancel offers
        // that no longer require connector work.
        if let Poll::Ready(output) = body.as_mut().poll(context) {
            self.body = None;
            return Poll::Ready(output.map(WorkflowStep::Done));
        }
        if let Some(request) = self.requests.pop() {
            return Poll::Ready(Ok(WorkflowStep::Request(request)));
        }
        Poll::Pending
    }
}

/// Yield, request, or completion produced by advancing a [`Coroutine`].
///
/// Yielded items are removed from the pending queue before this step returns. Requests carry their
/// own replies.
pub enum CoroutineStep<P: Send + 'static, Y: Send, O: Send + 'static = ()> {
    /// A yielded item.
    Yield(Y),
    /// Connector work offered by the coroutine.
    Request(P),
    /// The coroutine completed.
    Done(O),
}

/// Independently driven coroutine with owned request state.
///
/// The coroutine owns its request channel and may borrow captured operation state for `'a`.
pub struct Coroutine<'a, P: Send + 'static, Y: Send + 'a, O: Send + 'static = ()> {
    requests: Arc<Channel<P>>,
    generator: BoxedBoundGenerator<'a, Y, O>,
}

/// Independently driven coroutine that owns all captured state.
pub type StaticCoroutine<P, Y, O = ()> = Coroutine<'static, P, Y, O>;

impl<'a, P: Send + 'static, Y: Send + 'a, O: Send + 'static> Coroutine<'a, P, Y, O> {
    /// Construct a coroutine around an unpolled generator body.
    #[cfg_attr(not(any(feature = "internal-api", test)), expect(dead_code))]
    #[internal_api]
    pub(crate) fn new(
        make_generator: impl FnOnce(Arc<Channel<P>>) -> GeneratorBody<'a, Y, O>,
    ) -> Self {
        let channel = Arc::new(Channel::default());
        Self {
            requests: Arc::clone(&channel),
            generator: Box::new(make_generator(channel)),
        }
    }

    /// Tries to advance to the next yielded item, request, or completion without waiting.
    ///
    /// Polls the coroutine once and returns with [`KernelError::WouldBlock`] if no next step is
    /// immediately available. This happens if the coroutine is blocked on one or more outstanding
    /// [`CoroutineStep::Request`]; callers can unblock it by invoking the requests'
    /// [`Reply::send`] (or dropping them) before calling this method again.
    ///
    /// Calling this method after receiving [`CoroutineStep::Done`] is a logic error.
    pub fn try_advance(&mut self) -> KernelResult<CoroutineStep<P, Y, O>> {
        match self.poll_step(&mut noop_context()) {
            Poll::Ready(step) => step,
            Poll::Pending => Err(KernelError::WouldBlock),
        }
    }

    /// Advances to the next yielded item, request, or completion, waiting asynchronously if the
    /// coroutine is blocked on one or more outstanding [`CoroutineStep::Request`]. Invoke the
    /// requests' [`Reply::send`] (or drop them) to unblock the coroutine.
    ///
    /// Calling this method after receiving [`CoroutineStep::Done`] is a logic error.
    pub async fn advance(&mut self) -> KernelResult<CoroutineStep<P, Y, O>> {
        poll_fn(|context| self.poll_step(context)).await
    }

    fn poll_step(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<KernelResult<CoroutineStep<P, Y, O>>> {
        Poll::Ready(match Pin::new(&mut *self.generator).poll_step(context) {
            Poll::Ready(Ok(GeneratorStep::Yield(item))) => Ok(CoroutineStep::Yield(item)),
            Poll::Ready(Ok(GeneratorStep::Done(output))) => Ok(CoroutineStep::Done(output)),
            Poll::Ready(Err(err)) => Err(err),
            Poll::Pending => match self.requests.pop() {
                Some(request) => Ok(CoroutineStep::Request(request)),
                None => return Poll::Pending,
            },
        })
    }

    /// Bind an unbound generator to an owned request channel.
    pub fn from_generator(generator: impl Generator<P, Item = Y, Output = O> + 'a) -> Self {
        let requests = Arc::new(Channel::default());
        let generator = generator.bind_to(generator::ChannelBinding::Owned(Arc::clone(&requests)));
        Self {
            generator: Box::new(generator),
            requests,
        }
    }
}

impl<'a, P: Send + 'static, Y: Send + 'a, O: Send + 'static>
    From<Box<dyn Generator<P, Item = Y, Output = O> + 'a>> for Coroutine<'a, P, Y, O>
{
    fn from(generator: Box<dyn Generator<P, Item = Y, Output = O> + 'a>) -> Self {
        let requests = Arc::new(Channel::default());
        Self {
            generator: generator
                .bind_boxed(generator::ChannelBinding::Owned(Arc::clone(&requests))),
            requests,
        }
    }
}

/// Creates a workflow for a specific request vocabulary.
///
/// The `|channel| future` form forwards one future as the workflow body. Use an explicit async
/// closure for multi-step control flow. A forwarded future keeps its error type, and an explicit
/// async closure ends in [`KernelError`].
///
/// A workflow owns its request channel but can borrow its inputs.
///
/// ```
/// use delta_kernel::coroutine::{Channel, Workflow, WorkflowStep, workflow};
/// use delta_kernel::{KernelError, KernelResult};
///
/// enum Request {}
///
/// async fn length(_channel: &Channel<Request>, value: &str) -> KernelResult<usize> {
///     Ok(value.len())
/// }
///
/// fn length_workflow(value: &str) -> Workflow<'_, Request, usize> {
///     workflow!(Request, |channel| length(channel, value))
/// }
///
/// let value = String::from("delta");
/// let mut workflow = length_workflow(&value);
/// assert!(matches!(workflow.try_advance()?, WorkflowStep::Done(5)));
/// # Ok::<(), KernelError>(())
/// ```
///
/// See [Define a custom request](crate::coroutine::kernel::channel#define-a-custom-request)
/// for a workflow with a custom vocabulary.
#[internal_api]
macro_rules! workflow {
    ($request:ty, |$channel:ident| $future:expr $(,)?) => {
        $crate::coroutine::BodyFn::<_, $request, _, _>::new(async move |$channel| ($future).await)
            .into_workflow_with($crate::coroutine::BodyFn::witness)
    };
    ($request:ty, $body:expr $(,)?) => {
        $crate::coroutine::BodyFn::<_, $request, _>::new($body)
            .into_workflow_with($crate::coroutine::BodyFn::witness)
    };
}

/// Creates a workflow that owns all captured state.
///
/// The `|channel| future` form forwards one future as the workflow body. Use an explicit async
/// closure for multi-step control flow. A forwarded future keeps its error type, and an explicit
/// async closure ends in [`KernelError`].
///
/// Use [`workflow!`] if the body needs to borrow caller state.
#[internal_api]
macro_rules! static_workflow {
    ($request:ty, |$channel:ident| $future:expr $(,)?) => {
        $crate::coroutine::BodyFn::<_, $request, _, _>::new(async move |$channel| ($future).await)
            .into_workflow_with::<'static, _>($crate::coroutine::BodyFn::witness)
    };
    ($request:ty, $body:expr $(,)?) => {
        $crate::coroutine::BodyFn::<_, $request, _>::new($body)
            .into_workflow_with::<'static, _>($crate::coroutine::BodyFn::witness)
    };
}

/// Creates a [`Coroutine`] for a specific request vocabulary.
///
/// The coroutine owns its request channel but can borrow its inputs. Its driver handles requests,
/// receives yielded items, and receives the final output separately.
///
/// The `|channel| future` form forwards one future as the coroutine body. Use an explicit async
/// closure for multi-step control flow.
///
/// ```
/// use delta_kernel::coroutine::{ChannelExchange, CoroutineStep, Reply, coroutine};
/// use delta_kernel::KernelError;
///
/// enum Request {
///     Length(String, Reply<usize>),
/// }
///
/// let mut coroutine = coroutine!(Request, async move |channel| {
///     let length = channel.exchange("delta".to_owned(), Request::Length).await?;
///     channel.yield_item(length).await;
///     Ok(length * 2)
/// });
///
/// let CoroutineStep::Request(Request::Length(value, reply)) = coroutine.try_advance()? else {
///     panic!("expected a length request");
/// };
/// reply.send(Ok(value.len()));
/// assert!(matches!(coroutine.try_advance()?, CoroutineStep::Yield(5)));
/// assert!(matches!(coroutine.try_advance()?, CoroutineStep::Done(10)));
/// # Ok::<(), KernelError>(())
/// ```
#[cfg(feature = "internal-api")]
#[internal_api]
macro_rules! coroutine {
    ($request:ty, |$channel:ident| $future:expr $(,)?) => {
        $crate::coroutine::coroutine!($request, async move |$channel| ($future).await)
    };
    ($request:ty, $body:expr $(,)?) => {
        $crate::coroutine::Coroutine::<$request, _, _>::new(move |channel| {
            $crate::coroutine::generator::generator!(channel, $body)
        })
    };
}

/// Creates a [`StaticCoroutine`] that owns all captured state.
///
/// The `|channel| future` form forwards one future as the coroutine body. Use an explicit async
/// closure for multi-step control flow.
///
/// ```compile_fail
/// use delta_kernel::coroutine::static_coroutine;
///
/// enum Request {}
///
/// fn borrow<'a>(value: &'a str) {
///     let _coroutine = static_coroutine!(Request, async move |channel| {
///         channel.yield_item(value).await;
///         Ok(())
///     });
/// }
/// ```
#[internal_api]
macro_rules! static_coroutine {
    ($request:ty, |$channel:ident| $future:expr $(,)?) => {
        $crate::coroutine::static_coroutine!($request, async move |$channel| ($future).await)
    };
    ($request:ty, $body:expr $(,)?) => {
        $crate::coroutine::StaticCoroutine::<$request, _, _>::new(move |channel| {
            $crate::coroutine::generator::generator!(channel, $body)
        })
    };
}

/// Drives a workflow to completion using a caller-provided request handler.
///
/// The handler expression runs once for each [`WorkflowStep::Request`] and must produce `()`.
/// [`WorkflowStep::Done`] returns the workflow output. The handler is expanded in the caller's
/// context, so it may use `?`, `.await`, `return`, and `break`.
#[pub_macro]
macro_rules! drive_workflow {
    ($workflow:expr, |$request:ident| $handler:expr) => {{
        let mut workflow = $workflow;
        loop {
            match workflow.try_advance()? {
                $crate::coroutine::WorkflowStep::Done(output) => break output,
                $crate::coroutine::WorkflowStep::Request($request) => $handler,
            }
        }
    }};
}

/// Asynchronously drives a workflow to completion using a caller-provided request handler.
///
/// The handler expression runs once for each [`WorkflowStep::Request`] and must produce `()`.
/// [`WorkflowStep::Done`] returns the workflow output. The handler is expanded in the caller's
/// context, so it may use `?`, `.await`, `return`, and `break`.
///
/// Serve each request and send its reply before the macro advances the workflow again. For
/// concurrent handling, write a driver loop around [`Workflow::advance`].
///
/// ```no_run
/// use delta_kernel::KernelResult;
/// use delta_kernel::coroutine::drive_workflow_async;
/// use delta_kernel::coroutine::kernel::{Request, Workflow};
///
/// async fn respond(_request: Request) -> KernelResult<()> {
///     todo!("serve the request and send its reply")
/// }
///
/// async fn run<O>(workflow: Workflow<'_, O>) -> KernelResult<O> {
///     Ok(drive_workflow_async!(workflow, |request| respond(request).await?))
/// }
/// ```
#[pub_macro]
macro_rules! drive_workflow_async {
    ($workflow:expr, |$request:ident| $handler:expr) => {{
        let mut workflow = $workflow;
        loop {
            match workflow.advance().await? {
                $crate::coroutine::WorkflowStep::Done(output) => break output,
                $crate::coroutine::WorkflowStep::Request($request) => $handler,
            }
        }
    }};
}

/// Create a task context backed by a no-op waker.
pub(crate) fn noop_context() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// Locks a coroutine-internal mutex, recovering the inner guard if poisoned.
///
/// Coroutine mutexes only guard tiny state or queue updates with no caller code, executor
/// callbacks, or generic `Drop` implementations under the lock, so poisoning is unreachable in
/// practice; in debug builds it triggers a `debug_assert!`.
fn lock_unpoisoned<'a, T>(mutex: &'a Mutex<T>, name: &str) -> MutexGuard<'a, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            debug_assert!(false, "{name} mutex poisoned");
            poisoned.into_inner()
        }
    }
}

#[doc(inline)]
#[internal_api]
#[cfg_attr(not(feature = "internal-api"), expect(unused_imports))]
pub(crate) use self::generator::{
    BoundGenerator, BoxedBoundGenerator, Generator, GeneratorBody, GeneratorExt, GeneratorStep,
};

// cbindgen ignores cfg gates on module declarations. Ignore both arms so coroutine-only generic
// aliases are not registered or monomorphized into the C API.
#[cfg(feature = "internal-api")]
/// cbindgen:ignore
pub mod generator;
#[cfg(not(feature = "internal-api"))]
/// cbindgen:ignore
#[allow(unreachable_pub)]
#[cfg_attr(not(test), expect(dead_code, unused_imports))]
pub(crate) mod generator;

pub use self::channel::Reply;
#[doc(inline)]
#[internal_api]
pub(crate) use self::channel::{Channel, ChannelExchange, KernelFuture};
pub use self::pagination::{Cursor, Page, PageRequest, PagedOperation};
#[doc(hidden)]
#[internal_api]
pub(crate) use self::workflow::BodyFn;

mod channel;
mod pagination;
mod witness;
#[cfg_attr(not(any(feature = "internal-api", test)), expect(dead_code))]
mod workflow;

/// cbindgen:ignore
pub mod kernel;

#[cfg(test)]
mod tests;
