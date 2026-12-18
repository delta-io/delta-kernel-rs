//! Kernel-side construction of workflows and typed connector operations.
//!
//! Kernel operations are async functions that receive a [`Channel`]. [`ChannelExt`] methods post
//! the corresponding [`Request`] and suspend until the connector completes its reply. The
//! [`static_workflow!`] macro wraps such a function in a connector-driven
//! [`StaticWorkflow`](super::StaticWorkflow) that owns its channel.
//!
//! # Define a custom request
//!
//! To define requests outside Kernel's vocabulary, use the generic [`Channel<P>`] instead of this
//! module's [`Channel`] alias. This example defines a request for file size and uses it twice in a
//! workflow. The driver answers from an in-memory index.
//!
//! [`Channel<P>`]: crate::coroutine::Channel
//!
//! ```
//! use std::collections::HashMap;
//!
//! use delta_kernel::KernelError;
//! use delta_kernel::coroutine::{
//!     Channel, ChannelExchange, KernelFuture, Reply, WorkflowStep, workflow,
//! };
//!
//! enum Request {
//!     FileSize(String, Reply<u64>),
//! }
//!
//! trait FileRequests: ChannelExchange<Request> {
//!     fn file_size(&self, path: &str) -> impl KernelFuture<u64> {
//!         self.exchange(path.to_owned(), Request::FileSize)
//!     }
//! }
//!
//! impl FileRequests for Channel<Request> {}
//!
//! let mut workflow = workflow!(Request, async move |channel| {
//!     let first = channel.file_size("data-1.parquet").await?;
//!     let second = channel.file_size("data-2.parquet").await?;
//!     Ok(first + second)
//! });
//!
//! let sizes = HashMap::from([("data-1.parquet", 12), ("data-2.parquet", 30)]);
//! let total = loop {
//!     match workflow.try_advance()? {
//!         WorkflowStep::Request(Request::FileSize(path, reply)) => {
//!             let size = sizes
//!                 .get(path.as_str())
//!                 .copied()
//!                 .ok_or_else(|| KernelError::generic(format!("unknown file: {path}")));
//!             reply.send(size);
//!         }
//!         WorkflowStep::Done(total) => break total,
//!     }
//! };
//! assert_eq!(total, 42);
//! # Ok::<(), KernelError>(())
//! ```

use delta_kernel_derive::internal_api;

use super::Request;
use crate::coroutine::{ChannelExchange, Cursor, KernelFuture, Page, PageRequest, PagedOperation};

/// Kernel's [`crate::coroutine::Channel`] specialized to [`Request`].
///
/// Workflow bodies take this as an async-function argument.
#[internal_api]
pub(crate) type Channel = crate::coroutine::Channel<Request>;

/// Typed Kernel operations posted through a request channel.
#[internal_api]
#[allow(async_fn_in_trait)]
#[cfg_attr(not(feature = "internal-api"), expect(dead_code))]
pub(crate) trait ChannelExt: ChannelExchange<Request> {
    /// Initialize `operation` via [`PageRequest::Prepare`] without fetching its first page.
    fn prepare_paged<Op>(&self, operation: Op) -> impl KernelFuture<Cursor<Op>>
    where
        Op: PagedOperation,
        PageRequest<Op>: Into<Request>,
    {
        self.exchange(operation, PageRequest::Prepare)
    }

    /// Fetch the next page for `cursor` via [`PageRequest::Next`].
    fn next_page<Op>(&self, cursor: Cursor<Op>) -> impl KernelFuture<Page<Op>>
    where
        Op: PagedOperation,
        PageRequest<Op>: Into<Request>,
    {
        self.exchange(cursor, PageRequest::Next)
    }
}

impl ChannelExt for Channel {}

/// Creates an unpolled [`StaticWorkflow`](super::StaticWorkflow) from a static workflow body.
#[internal_api]
macro_rules! static_workflow {
    ($($body:tt)+) => {
        $crate::coroutine::static_workflow!($crate::coroutine::kernel::Request, $($body)+)
    };
}
