//! Kernel-side construction of workflows and typed connector operations.
//!
//! Kernel operations are async functions that receive a [`Channel`]. [`ChannelExt`] methods post
//! the corresponding [`Request`] and suspend until the connector completes its reply. The
//! [`static_workflow!`] macro wraps such a function in a connector-driven
//! [`StaticWorkflow`](super::StaticWorkflow) that owns its channel.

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
