//! Synchronous execution of Kernel request workflows.

#[cfg(feature = "declarative-plans")]
use std::any::Any;

#[cfg(feature = "declarative-plans")]
use delta_kernel_derive::internal_api;

#[cfg(feature = "declarative-plans")]
use super::{PlanRequest, Request, Workflow, WorkflowStep};
#[cfg(feature = "declarative-plans")]
use crate::coroutine::{Cursor, Page, PageRequest, PagedOperation, Reply};
#[cfg(feature = "declarative-plans")]
use crate::plans::{Operation, PlanExecutor, PlanResult};
#[cfg(feature = "declarative-plans")]
use crate::{
    EngineData, FileDataReadResultIterator, KernelError, KernelResult, KernelResultIterator,
};

/// Maps a paged request onto synchronous Engine state stored in an opaque cursor.
#[cfg(feature = "declarative-plans")]
trait EnginePagination<Op: PagedOperation> {
    type State: Any + Send;

    fn prepare(&self, operation: Op) -> KernelResult<Self::State>;

    fn next(&self, state: Self::State) -> KernelResult<Page<Op>>;
}

#[cfg(feature = "declarative-plans")]
fn respond_paged<C, Op>(connector: &C, request: PageRequest<Op>) -> KernelResult<()>
where
    C: EnginePagination<Op>,
    Op: PagedOperation,
{
    match request {
        PageRequest::Prepare(operation, reply) => {
            complete(reply, connector.prepare(operation).map(Cursor::new))
        }
        PageRequest::Next(cursor, reply) => complete(
            reply,
            cursor.into_inner().and_then(|state| connector.next(state)),
        ),
    }
}

/// Drives the query requests of `workflow` through `executor`, one batch per page.
///
/// The executor must own the scope of any retained relations referenced by the workflow.
/// If the executor cancels, the workflow gets one poll to react before the driver abandons it.
#[cfg(feature = "declarative-plans")]
#[internal_api]
pub(crate) fn drive_with_plan_executor<O>(
    executor: &dyn PlanExecutor,
    workflow: Workflow<'_, O>,
) -> KernelResult<O> {
    drive_connector(&PlanExecutorConnector(executor), workflow)
}

#[cfg(feature = "declarative-plans")]
struct PlanExecutorConnector<'a>(&'a dyn PlanExecutor);

#[cfg(feature = "declarative-plans")]
impl ConnectorRespond for PlanExecutorConnector<'_> {
    fn respond(&self, request: Request) -> KernelResult<()> {
        match request {
            Request::ExecutePlan(PlanRequest::Query(request)) => respond_paged(self, request),
        }
    }
}

/// Serves one coroutine request, replying through the request's reply handle.
#[cfg(feature = "declarative-plans")]
trait ConnectorRespond {
    fn respond(&self, request: Request) -> KernelResult<()>;
}

#[cfg(feature = "declarative-plans")]
fn drive_connector<O, E: From<KernelError>>(
    connector: &impl ConnectorRespond,
    mut workflow: Workflow<'_, O, E>,
) -> KernelResult<O, E> {
    loop {
        let request = match workflow.try_advance()? {
            WorkflowStep::Done(output) => return Ok(output),
            WorkflowStep::Request(request) => request,
        };
        if let Err(error) = connector.respond(request) {
            if matches!(error.without_backtrace(), KernelError::Cancelled) {
                let step = workflow.try_advance();
                // Drop the workflow first so dropping a new reply cannot reject a live request.
                drop(workflow);
                drop(step);
            }
            return Err(error.into());
        }
    }
}

#[cfg(feature = "declarative-plans")]
impl EnginePagination<Operation> for PlanExecutorConnector<'_> {
    type State = FileDataReadResultIterator;

    fn prepare(&self, operation: Operation) -> KernelResult<Self::State> {
        match operation {
            Operation::QueryPlan(plan) => self.0.execute_plan(plan).and_then(PlanResult::into_data),
            Operation::IoOperation(_) => Err(KernelError::unsupported(
                "Only query plans can execute through a paged plan request",
            )),
        }
    }

    fn next(&self, state: Self::State) -> KernelResult<Page<Operation>> {
        next_engine_data(state)
    }
}

#[cfg(feature = "declarative-plans")]
fn complete<In: Send + 'static>(reply: Reply<In>, result: KernelResult<In>) -> KernelResult<()> {
    match result {
        Err(error) if matches!(error.without_backtrace(), KernelError::Cancelled) => {
            // Preserve the original cancellation and any backtrace for the synchronous caller.
            reply.send(Err(KernelError::Cancelled));
            Err(error)
        }
        result => {
            reply.send(result);
            Ok(())
        }
    }
}

/// Data reads return one batch per page, which keeps pulls lazy.
#[cfg(feature = "declarative-plans")]
fn next_engine_data<Op>(reads: FileDataReadResultIterator) -> KernelResult<Page<Op>>
where
    Op: PagedOperation<Page = Vec<KernelResult<Box<dyn EngineData>>>>,
{
    next_page(reads, 1)
}

/// Pulls up to `size` (which must be positive) items from `items` into one page.
///
/// A full page carries a cursor for the remaining items; a short page ends the stream. An
/// item-level [`KernelError::Cancelled`] becomes a page error so the drive aborts like it does for
/// every other cancelled request.
#[cfg(feature = "declarative-plans")]
fn next_page<Op, T>(
    mut items: impl KernelResultIterator<T> + 'static,
    size: usize,
) -> KernelResult<Page<Op>>
where
    Op: PagedOperation<Page = Vec<KernelResult<T>>>,
    T: Send + 'static,
{
    let mut data = Vec::new();
    for item in items.by_ref().take(size) {
        match item {
            Err(error) if matches!(error.without_backtrace(), KernelError::Cancelled) => {
                return Err(error);
            }
            item => data.push(item),
        }
    }
    let next = (data.len() == size).then(|| Cursor::new(items));
    Ok(Page { data, next })
}
