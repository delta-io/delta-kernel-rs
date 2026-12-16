# Driving connector workflows

To run a declarative filesystem commit on your own runtime, drive the commit as a workflow.
You decide when to advance Kernel and how to execute its write plan.

Before driving a workflow, make sure you understand [the connector's role](./overview.md).

> [!NOTE]
> Enable the experimental `declarative-plans` feature on `delta_kernel`. See
> [Feature flags](../concepts/feature_flags.md) for what experimental support means.

## Choose how to run the commit

Use the [filesystem commit workflow] if your connector needs to control scheduling or handle
requests directly. You supply **actions**, the records to write to the Delta transaction log,
as ordered `RelationRef` handles. Pass the commit's target and version in `CommitMetadata`.
Keep the relations available to your query runner until the workflow finishes.

If you already use a `PlanExecutor`, call
[`Committer::commit_declarative`] instead. It uses the same commit workflow and serves the plan
requests for you.

The workflow writes prepared actions. It doesn't build a declarative transaction or commit to a
catalog-managed table. If you only need to write a JSON file without handling commit conflicts,
use [`write_commit_json_declarative_workflow`].

## Serve the plan requests

A **workflow** is a Kernel operation that can ask your connector to perform work before it
produces a final result. Creating the workflow does no I/O. As you advance it, it can return a
[`Request`] with a single-use `Reply`. Serve the request and send the reply to unblock the
operation.

This synchronous driver accepts your query runner as `execute`. The runner executes the plan
and returns an iterator over its result batches.
Store the iterator in a **cursor**, the connector's state for resuming the query.
This driver returns one batch per page.

```rust
# extern crate delta_kernel;
# use delta_kernel::committer::{CommitMetadata, CommitResponse, FileSystemCommitter};
# use delta_kernel::coroutine::kernel::{PlanRequest, Request};
# use delta_kernel::coroutine::{Cursor, Page, PageRequest, drive_workflow};
# use delta_kernel::plans::{Operation, Plan, RelationRef};
# use delta_kernel::{FileDataReadResultIterator, KernelError, KernelResult};
fn commit(
    actions: Vec<RelationRef>,
    metadata: CommitMetadata,
    mut execute: impl FnMut(Plan) -> KernelResult<FileDataReadResultIterator>,
) -> KernelResult<CommitResponse> {
    let workflow = FileSystemCommitter::commit_declarative_workflow(actions, metadata);
    let response = drive_workflow!(workflow, |request| {
        let Request::ExecutePlan(PlanRequest::Query(request)) = request;
        match request {
            PageRequest::Prepare(Operation::QueryPlan(plan), reply) => {
                reply.send(execute(plan).map(Cursor::new));
            }
            PageRequest::Prepare(Operation::IoOperation(_), reply) => {
                reply.send(Err(KernelError::unsupported("expected a query plan")));
            }
            PageRequest::Next(cursor, reply) => {
                let page = cursor.into_inner::<FileDataReadResultIterator>().map(|mut batches| {
                    match batches.next() {
                        Some(batch) => Page::new(vec![batch], Some(Cursor::new(batches))),
                        None => Page::new(Vec::new(), None),
                    }
                });
                reply.send(page);
            }
        }
    });
    Ok(response)
}
```

Send operation errors to Kernel through the reply or the result batches. For example, a write
that finds the destination file already present must report `KernelError::FileAlreadyExists`
so Kernel can return `CommitResponse::Conflict`. Returning that error directly from the driver
would bypass conflict handling.

## Control execution and cancellation

To await each request on your runtime, use [`drive_workflow_async!`] with an async request
handler. To serve several outstanding requests concurrently, write your own driver loop around
[`Workflow::advance`]. Your driver controls scheduling and limits the work in flight.

To cancel a workflow you drive, stop dispatching requests and drop the workflow. Cancel any
in-flight connector work separately. Dropping the workflow doesn't undo a completed write.
The synchronous `PlanExecutor` adapter delivers an executor's cancellation error and
polls Kernel once for cleanup. It serves no further requests and returns the cancellation error.

Connector work runs outside the workflow's tracing span. To group both in a trace, put the
driver and the work it starts under a span you own.

## What's next

- [The `EngineData` trait](./engine_data.md) describes the data you return in query result batches.
- [The Engine trait](../concepts/engine_trait.md) explains how you supply I/O and computation
  for APIs that take an `Engine`.

[filesystem commit workflow]: https://docs.rs/delta_kernel/latest/delta_kernel/committer/struct.FileSystemCommitter.html#method.commit_declarative_workflow
[`Committer::commit_declarative`]: https://docs.rs/delta_kernel/latest/delta_kernel/committer/trait.Committer.html#method.commit_declarative
[`write_commit_json_declarative_workflow`]: https://docs.rs/delta_kernel/latest/delta_kernel/committer/fn.write_commit_json_declarative_workflow.html
[`Request`]: https://docs.rs/delta_kernel/latest/delta_kernel/coroutine/kernel/enum.Request.html
[`drive_workflow_async!`]: https://docs.rs/delta_kernel/latest/delta_kernel/coroutine/macro.drive_workflow_async.html
[`Workflow::advance`]: https://docs.rs/delta_kernel/latest/delta_kernel/coroutine/struct.Workflow.html#method.advance
