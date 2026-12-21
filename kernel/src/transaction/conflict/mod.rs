//! Conflicts of a commit with a concurrent writer.
//!
//! When the first commit call conflicts, Kernel lists the winning commits and returns them in a
//! [`ConflictView`]. The connector reads the winners and decides whether to start a next attempt.

mod view;
#[cfg(feature = "declarative-plans")]
mod winner_facts;
#[cfg(feature = "declarative-plans")]
mod winner_plan;

#[cfg(test)]
mod test_utils;

#[cfg(test)]
mod tests;

pub use view::ConflictView;
#[cfg(feature = "declarative-plans")]
pub use winner_facts::{WinnerFacts, winner_facts_columns};
