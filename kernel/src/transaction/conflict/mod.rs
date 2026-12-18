//! Conflicts of a commit with a concurrent writer.
//!
//! When the first commit call conflicts, Kernel lists the winning commits and returns them in a
//! [`ConflictView`]. The connector reads the winners and decides whether to start a next attempt.

mod view;

#[cfg(test)]
mod test_utils;

#[cfg(test)]
mod tests;

pub use view::ConflictView;
