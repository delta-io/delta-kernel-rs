//! Read-only integrity checks over original Delta transaction-log evidence.
//!
//! Use [`lint::inspect_commits`] for supplied original commit bytes or [`lint::inspect_table`]
//! for declarative acquisition through a Kernel plan executor. Both inspect an explicitly pinned
//! version and retain diagnostics, coverage gaps and owned evidence in [`lint::Report`].
//!
//! [`lint::Config`] selects metadata and content checks and warning promotion. Unsupported
//! obligations remain visible as coverage gaps. See [`lint::inspect_commits`] for a runnable
//! example.

pub mod lint;
