//! Default optimistic concurrency control: checks a transaction against the winning commits of a
//! conflict.
//!
//! This module needs the `occ` feature, which enables `delta_kernel/declarative-plans`.
//!
//! The connector declares what its transaction read with [`Reads`]. Kernel keeps no read set.
//! The connector stages the same changes in [`TxnInputs`] and checks them against the conflict
//! view that a commit returns.

mod checks;
mod occ_plan;
mod reads;
mod relations;
#[cfg(test)]
mod test_support;
mod txn_inputs;
mod winner_facts;
mod winner_rules;

use delta_kernel::KernelError;

pub use self::reads::{ReadFiles, ReadScope, Reads};
pub use self::txn_inputs::TxnInputs;
pub use self::winner_rules::WinnerRule;

/// Converts an error of a [`ConflictView`](delta_kernel::transaction::ConflictView) call into the
/// [`KernelError`] that this module returns. A Delta error becomes a generic error with its
/// message.
fn view_error(error: delta_kernel::Error) -> KernelError {
    match error {
        delta_kernel::Error::Kernel(error) => error,
        error => KernelError::generic(error.to_string()),
    }
}
