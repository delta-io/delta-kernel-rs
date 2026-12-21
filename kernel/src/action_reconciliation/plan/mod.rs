//! Declarative action sources and newest-action-wins replay shared by scans and checkpoints.
//!
//! Metadata planning filters and keys each source, then prepares its stats and partition values
//! before replay. Consumers apply pruning and retention at their required boundaries.

// Declarative callers land in separate stack layers.
#![allow(dead_code)]

use crate::expressions::{Expression as Expr, Predicate, col, lit};

pub(crate) mod action_set;
mod metadata_planner;
pub(crate) mod sources;
pub(crate) use metadata_planner::MetadataPlanner;

pub(crate) const VERSION: &str = "version";

/// Keeps every replayed action except expired transactions and removed domains. A transaction
/// expires when its `lastUpdated` is at or before `txn_cutoff`, or missing. Applied after replay,
/// so expired transactions and removed domains still hide older actions with the same key.
pub(crate) fn non_content_retention_predicate(txn_cutoff: Option<i64>) -> Predicate {
    let txn_retained = match txn_cutoff {
        Some(cutoff) => Predicate::or(
            col!("txn.appId").is_null(),
            col!("txn.lastUpdated").gt(lit(cutoff)),
        ),
        None => Predicate::TRUE,
    };
    Predicate::and(
        txn_retained,
        Expr::coalesce([col!("domainMetadata.removed"), lit(false)]).eq(lit(false)),
    )
}

#[cfg(test)]
mod tests;
