//! CRC computation with declarative plans.
//!
//! The plans group file actions by kind and file-size bin, and on a second branch by kind and
//! deleted-record bin, and Kernel folds the groups into the two histograms and totals. Transactions
//! and domain metadata are collected into bounded lists by one aggregate without grouping keys.
//! There are three plans:
//!
//! - **In memory**, after Kernel's own declarative commit:
//!   [`CommittedTransaction::incremental_crc_over_committed_actions`] advances the CRC at the
//!   previous version over the actions the commit wrote. The commit's transactions, domains,
//!   protocol and metadata come from the transaction. When the base CRC has `allFiles`, the
//!   deleted-record aggregate collects the commit's files to advance them.
//! - **Full:** [`full_crc`] computes the CRC at a snapshot's version from the live actions of the
//!   newest-action-wins replay that the scan and checkpoint plans share. Expired transactions and
//!   removed domains are dropped, as in checkpoints.
//! - **Incremental:** [`incremental_crc`] advances a CRC over the commit files after it. A branch
//!   reads each commit's operation, and an anti join drops the file actions its file statistics
//!   policy skips before the file statistics aggregate, which has no version. Kernel keeps the
//!   newest `txn` and `domainMetadata` per key. As in Delta, the incremental CRC omits
//!   `setTransactions` when the base or the target sets `delta.setTransactionRetentionDuration`,
//!   since a later change of the duration would make an expiry-filtered list wrong.
//!
//! `setTransactions` and `domainMetadata` are written only within [`CrcLimits`], as Delta does.
//! `allFiles` is written for tables with at most [`CrcLimits::all_files`] live files: the full and
//! incremental plans collect no files, so they write it only for a table without files, and the
//! in-memory plan advances a base CRC's. [`full_crc_plan`] and [`incremental_crc_plan`] return the
//! plans without running them.
//!
//! The plans sum file sizes and DV cardinalities with `Sum`, so the plan executor's `Sum` must fail
//! on LONG overflow. Kernel checks every total it adds up from the plan's rows, but cannot detect a
//! sum that an executor wrapped back to a non-negative value.
//!
//! [`CommittedTransaction::incremental_crc_over_committed_actions`]:
//!     crate::transaction::CommittedTransaction::incremental_crc_over_committed_actions

mod all_files;
mod committed;
mod common;
mod full;
mod incremental;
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

/// The most `setTransactions`, `domainMetadata` and `allFiles` entries a CRC holds. A CRC with
/// more entries omits the field, so readers replay the log for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrcLimits {
    /// Delta's `spark.databricks.delta.setTransactionsInCrc.maxAllowed`, 100 by default.
    pub set_transactions: usize,
    /// Delta's `spark.databricks.delta.domainMetadatasInCrc.maxAllowed`, 10 by default.
    pub domain_metadata: usize,
    /// Delta's `spark.databricks.delta.allFilesInCrc.thresholdNumFiles`, 50 by default.
    pub all_files: usize,
}

impl Default for CrcLimits {
    fn default() -> Self {
        Self {
            set_transactions: 100,
            domain_metadata: 10,
            all_files: 50,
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

/// The plan that aggregates the commit files after `base`'s version up to `snapshot`'s.
pub fn incremental_crc_plan(
    snapshot: &Snapshot,
    base: &Crc,
    limits: &CrcLimits,
) -> KernelResult<Plan> {
    if base.version >= snapshot.version() {
        return Err(base_not_older(base.version, snapshot.version()));
    }
    incremental::plan(base, &commits_after(snapshot, base.version)?, limits)
}

/// Advances `base` to `snapshot`'s version over the commit files after it. Returns `base`
/// unchanged when it is already at `snapshot`'s version, and fails when a total overflows.
pub fn incremental_crc(
    snapshot: &Snapshot,
    engine: &dyn Engine,
    base: &Crc,
    limits: &CrcLimits,
) -> KernelResult<Crc> {
    if base.version == snapshot.version() {
        return Ok(base.clone());
    }
    if base.version > snapshot.version() {
        return Err(base_not_older(base.version, snapshot.version()));
    }
    incremental::build_crc(
        engine.require_plan_executor()?.as_ref(),
        base,
        CrcTarget::from_snapshot(snapshot, engine)?,
        &commits_after(snapshot, base.version)?,
        limits,
    )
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

/// The commit files of `snapshot`'s log segment after `base_version`.
pub(crate) fn commits_after(
    snapshot: &Snapshot,
    base_version: Version,
) -> KernelResult<Vec<ParsedLogPath>> {
    let commits: Vec<ParsedLogPath> = snapshot
        .log_segment()
        .listed
        .ascending_commit_files
        .iter()
        .filter(|commit| commit.version > base_version)
        .cloned()
        .collect();
    if base_version < snapshot.version()
        && commits.first().map(|commit| commit.version) != Some(base_version + 1)
    {
        return Err(KernelError::ChecksumWriteUnsupported(format!(
            "Cannot advance the CRC at version {base_version}: the log segment does not list \
             commit {}",
            base_version + 1
        )));
    }
    Ok(commits)
}

/// The file-size bin boundaries of a CRC without a histogram.
pub(crate) fn default_size_boundaries() -> Vec<i64> {
    FileSizeHistogram::create_default()
        .sorted_bin_boundaries()
        .to_vec()
}

fn base_not_older(base: Version, version: Version) -> KernelError {
    KernelError::ChecksumWriteUnsupported(format!(
        "Cannot advance the CRC at version {base} to version {version}: the base must be older \
         than the snapshot"
    ))
}
