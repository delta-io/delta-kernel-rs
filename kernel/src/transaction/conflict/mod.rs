//! Conflicts of a commit with a concurrent writer.
//!
//! When the first commit call conflicts, Kernel lists the winning commits and returns them in a
//! [`ConflictView`]. The connector reads the winners and decides whether to start a next attempt.

#[cfg(feature = "declarative-plans")]
mod file_changes;
mod view;
#[cfg(feature = "declarative-plans")]
mod winner_actions;
#[cfg(feature = "declarative-plans")]
mod winner_facts;
#[cfg(feature = "declarative-plans")]
mod winner_plan;

#[cfg(test)]
mod test_utils;

#[cfg(test)]
mod tests;

#[cfg(feature = "declarative-plans")]
pub use file_changes::winner_file_columns;
pub use view::ConflictView;
#[cfg(feature = "declarative-plans")]
pub use winner_actions::{WinnerDomain, WinnerTxn, winner_domain_columns, winner_txn_columns};
#[cfg(feature = "declarative-plans")]
pub use winner_facts::{WinnerFacts, winner_facts_columns};
