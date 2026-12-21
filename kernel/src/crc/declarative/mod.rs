//! CRC computation with declarative plans.
//!
//! The plans group file actions by kind and file-size bin, and on a second branch by kind and
//! deleted-record bin, and Kernel folds the groups into the two histograms and totals. Transactions
//! and domain metadata are collected into bounded lists on a separate branch of the plan. There
//! are two plans:
//!
//! - **In memory**, after Kernel's own declarative commit:
//!   [`CommittedTransaction::incremental_crc_over_committed_actions`] advances the CRC at the
//!   previous version over the actions the commit wrote. The commit's transactions, domains,
//!   protocol and metadata come from the transaction.
//! - **Full:** [`full_crc`] computes the CRC at a snapshot's version from the live actions of the
//!   newest-action-wins replay that the scan and checkpoint plans share. Expired transactions and
//!   removed domains are dropped, as in checkpoints.
//!
//! `setTransactions` and `domainMetadata` are written only within [`CrcLimits`], as Delta does.
//! [`full_crc_plan`] returns the plan without running it.
//!
//! The plans sum file sizes and DV cardinalities with `Sum`, so the plan executor's `Sum` must fail
//! on LONG overflow. Kernel checks every total it adds up from the plan's rows, but cannot detect a
//! sum that an executor wrapped back to a non-negative value.
//!
//! [`CommittedTransaction::incremental_crc_over_committed_actions`]:
//!     crate::transaction::CommittedTransaction::incremental_crc_over_committed_actions

mod committed;
mod common;
mod full;
mod plan_result;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use committed::plan as committed_actions_plan;
pub(crate) use committed::{CommittedActions, build_crc as committed_actions_crc};

use crate::actions::{Metadata, Protocol};
use crate::crc::{Crc, CrcDelta, DomainMetadataState, FileSizeHistogram, SetTransactionState};
use crate::path::ParsedLogPath;
use crate::plans::Plan;
use crate::snapshot::{ChecksumWriteResult, Snapshot};
use crate::{Engine, KernelError, KernelResult, Result, Version};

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

/// The table version a CRC describes.
#[derive(Debug, Clone)]
pub(crate) struct CrcTarget {
    pub(crate) version: Version,
    pub(crate) protocol: Protocol,
    pub(crate) metadata: Metadata,
    pub(crate) in_commit_timestamp: Option<i64>,
}

impl CrcTarget {
    /// The target of `snapshot`'s version.
    pub(crate) fn from_snapshot(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Self> {
        let config = snapshot.table_configuration();
        Ok(Self {
            version: snapshot.version(),
            protocol: config.protocol().clone(),
            metadata: config.metadata().clone(),
            in_commit_timestamp: snapshot.get_in_commit_timestamp(engine)?,
        })
    }

    fn into_delta(self) -> CrcDelta {
        CrcDelta {
            protocol: Some(self.protocol),
            metadata: Some(self.metadata),
            in_commit_timestamp: self.in_commit_timestamp,
            domain_metadata_unknown: true,
            set_transactions_unknown: true,
            ..Default::default()
        }
    }
}

/// The plan that aggregates live actions at `snapshot`'s version.
pub fn full_crc_plan(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    limits: &CrcLimits,
) -> KernelResult<Plan> {
    full::plan(snapshot, engine, limits)
}

/// The full CRC at `snapshot`'s version: runs [`full_crc_plan`] on the engine's plan executor and
/// sums its bins. A live file with a missing or negative size or cardinality makes the file stats
/// [`Indeterminate`](crate::crc::FileStatsState::Indeterminate) with the reason. Fails when a total
/// overflows.
pub fn full_crc(snapshot: &Snapshot, engine: &dyn Engine, limits: &CrcLimits) -> KernelResult<Crc> {
    full::build_crc(snapshot, engine, limits)
}

/// Writes `crc` as the CRC file of `snapshot`'s version. Never replaces a CRC file: returns
/// [`ChecksumWriteResult::AlreadyExists`] when the snapshot lists one or another writer creates it
/// first.
pub fn write_crc(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    crc: &Crc,
) -> Result<ChecksumWriteResult> {
    if crc.version != snapshot.version() {
        return Err(KernelError::internal_error(format!(
            "Cannot write the CRC of version {} as the CRC of version {}",
            crc.version,
            snapshot.version()
        ))
        .into());
    }
    let listed = &snapshot.log_segment().listed.latest_crc_file;
    if listed
        .as_ref()
        .is_some_and(|file| file.version == snapshot.version())
    {
        return Ok(ChecksumWriteResult::AlreadyExists);
    }
    snapshot
        .table_configuration()
        .ensure_read_write_supported()?;
    let path = ParsedLogPath::new_crc(snapshot.table_root(), snapshot.version())?;
    match super::try_write_crc_file(engine, &path.location, crc) {
        Ok(_) => Ok(ChecksumWriteResult::Written),
        Err(KernelError::FileAlreadyExists(_)) => Ok(ChecksumWriteResult::AlreadyExists),
        Err(error) => Err(error.into()),
    }
}

/// The file-size bin boundaries of a CRC without a histogram.
pub(crate) fn default_size_boundaries() -> Vec<i64> {
    FileSizeHistogram::create_default()
        .sorted_bin_boundaries()
        .to_vec()
}
