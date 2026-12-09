//! Conflicts of a commit with a concurrent writer.
//!
//! When a commit conflicts, kernel lists the winning commits and returns them in a
//! [`ConflictView`]. Kernel checks only for its own landed attempt. The connector reads the
//! winners and decides whether to start a next attempt.

mod view;

#[cfg(test)]
mod tests;

pub use view::ConflictView;
