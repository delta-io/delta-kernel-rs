use std::sync::Arc;

use delta_kernel::Result;
use delta_kernel::transaction::CommitResult;

use super::ExclusiveCommittedTransaction;
use crate::handle::Handle;
use crate::{OptionalValue, SharedSnapshot};

/// Converts a [`CommitResult`] to an owned FFI handle, or returns an error when the commit was not
/// successful.
///
/// The returned handle owns the committed transaction and must be released with
/// [`free_committed_transaction`].
// TODO(#3504): Preserve retryable and conflicted transaction state across the FFI boundary.
pub(super) fn commit_result_to_committed_handle<STATE>(
    result: Result<CommitResult<STATE>>,
) -> Result<Handle<ExclusiveCommittedTransaction>> {
    match result? {
        CommitResult::Committed(committed) => Ok(Box::new(committed).into()),
        CommitResult::Retryable(_) => Err(delta_kernel::KernelError::unsupported(
            "commit failed: retryable transaction not supported in FFI (yet)",
        )
        .into()),
        CommitResult::Conflicted(conflicted) => Err(delta_kernel::KernelError::generic(format!(
            "commit conflict at version {}",
            conflicted.conflict_version()
        ))
        .into()),
        _ => Err(delta_kernel::KernelError::generic("unknown commit result").into()),
    }
}

/// Free a committed-transaction handle.
///
/// # Safety
/// `txn` must be a valid handle and is consumed. Do not use or free it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_committed_transaction(txn: Handle<ExclusiveCommittedTransaction>) {
    unsafe { txn.drop_handle() }
}

/// Read the committed version without consuming the handle.
///
/// # Safety
/// `txn` must be a valid handle and is borrowed for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn committed_transaction_version(
    txn: &Handle<ExclusiveCommittedTransaction>,
) -> u64 {
    unsafe { txn.as_ref() }.commit_version()
}

/// Return a fresh handle for the post-commit snapshot when one is available.
///
/// The returned snapshot handle is independently owned. This does not consume `txn`.
///
/// # Safety
/// `txn` must be a valid handle and is borrowed for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn committed_transaction_post_commit_snapshot(
    txn: &Handle<ExclusiveCommittedTransaction>,
) -> OptionalValue<Handle<SharedSnapshot>> {
    unsafe { txn.as_ref() }
        .post_commit_snapshot()
        .map(|snapshot| Arc::clone(snapshot).into())
        .into()
}
