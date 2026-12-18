//! Default optimistic concurrency control: checks a transaction against the winning commits of a
//! conflict.
//!
//! This module needs the `occ` feature, which enables `delta_kernel/declarative-plans`.
//!
//! The connector declares what its transaction read with [`Reads`]. Kernel keeps no read set.

mod reads;
#[cfg(test)]
mod test_support;
mod txn_inputs;

pub use self::reads::{ReadFiles, ReadScope, Reads};
