//! CRC computation with declarative plans.
//!
//! After Kernel's own declarative commit,
//! [`CommittedTransaction::incremental_crc_over_committed_actions`] advances the CRC at the
//! previous version over the actions the commit wrote. A plan groups the commit's adds and removes
//! by kind and file-size bin, and on a second branch by kind and deleted-record bin, and Kernel
//! folds the groups into the two histograms and totals. The commit's transactions, domains,
//! protocol and metadata come from the transaction.
//!
//! `setTransactions` and `domainMetadata` are written only within [`CrcLimits`], as Delta does.
//!
//! The plans sum file sizes and DV cardinalities with `Sum`, so the plan executor's `Sum` must fail
//! on LONG overflow. Kernel checks every total it adds up from the plan's rows, but cannot detect a
//! sum that an executor wrapped back to a non-negative value.
//!
//! [`CommittedTransaction::incremental_crc_over_committed_actions`]:
//!     crate::transaction::CommittedTransaction::incremental_crc_over_committed_actions

mod committed;
mod common;
mod plan_result;

#[cfg(test)]
pub(crate) use committed::plan as committed_actions_plan;
pub(crate) use committed::{CommittedActions, build_crc as committed_actions_crc};

use crate::crc::{Crc, DomainMetadataState, FileSizeHistogram, SetTransactionState};

/// The most `setTransactions` and `domainMetadata` entries a CRC holds. A CRC with
/// more entries omits the field, so readers replay the log for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrcLimits {
    /// Delta's `spark.databricks.delta.setTransactionsInCrc.maxAllowed`, 100 by default.
    pub set_transactions: usize,
    /// Delta's `spark.databricks.delta.domainMetadatasInCrc.maxAllowed`, 10 by default.
    pub domain_metadata: usize,
}

impl Default for CrcLimits {
    fn default() -> Self {
        Self {
            set_transactions: 100,
            domain_metadata: 10,
        }
    }
}

impl CrcLimits {
    /// Marks `crc`'s transactions or domains partial, so the CRC file omits them, when there are
    /// more than the limit.
    pub(crate) fn apply(&self, crc: &mut Crc) {
        if let SetTransactionState::Complete(map) = &mut crc.set_transaction_state
            && map.len() > self.set_transactions
        {
            crc.set_transaction_state = SetTransactionState::Partial(std::mem::take(map));
        }
        if let DomainMetadataState::Complete(map) = &mut crc.domain_metadata_state
            && map.len() > self.domain_metadata
        {
            crc.domain_metadata_state = DomainMetadataState::Partial(std::mem::take(map));
        }
    }
}

/// The file-size bin boundaries of a CRC without a histogram.
pub(crate) fn default_size_boundaries() -> Vec<i64> {
    FileSizeHistogram::create_default()
        .sorted_bin_boundaries()
        .to_vec()
}
