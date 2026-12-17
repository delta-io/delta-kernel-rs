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
mod winner_rules;

pub use self::reads::{ReadFiles, ReadScope, Reads};
pub use self::txn_inputs::TxnInputs;
pub use self::winner_rules::WinnerRule;
