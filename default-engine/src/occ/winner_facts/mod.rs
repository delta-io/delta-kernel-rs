//! The facts of each winning commit that the default checks read.
//!
//! A [`ConflictView`] returns the facts, the `txn` actions and the `domainMetadata` actions of the
//! winners as three plans in no defined order. [`read_winner_facts`] runs the plans, joins their
//! rows by version, validates them and compares the `metaData` of each winner with the metadata
//! before it.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt::Display;

use delta_kernel::plans::{PlanExecutor, PlanExecutorExt as _};
use delta_kernel::transaction::{self, ConflictView, WinnerDomain, WinnerTxn};
use delta_kernel::{KernelError, KernelResult, Version};

use super::view_error;

/// The facts of one winning commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WinnerFacts {
    /// The version of the winning commit.
    pub(super) version: Version,
    /// The `operation` of the commit's `commitInfo` action. `None` when the commit has no
    /// `commitInfo` action, or when that action has no operation.
    pub(super) operation: Option<String>,
    /// The `isBlindAppend` flag of the commit's `commitInfo` action. `false` when the action or
    /// the flag is absent.
    pub(super) is_blind_append: bool,
    /// Whether the commit has a top-level `checkpoint` action, which marks a manifest commit.
    pub(super) is_manifest_commit: bool,
    /// Whether the commit has a top-level `protocol` action.
    pub(super) changes_protocol: bool,
    /// The metadata change of the commit. `None` when the commit has no top-level `metaData`
    /// action.
    pub(super) metadata: Option<MetadataChange>,
    /// The application IDs of the commit's top-level `txn` actions.
    pub(super) app_ids: Vec<String>,
    /// The commit's top-level `domainMetadata` actions.
    pub(super) domains: Vec<DomainChange>,
}

/// The `metaData` action of a winning commit, compared with the metadata before the commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MetadataChange {
    /// `true` when the commit sets `commitInfo.tags."delta.identity.schemaUpdate"` to exactly
    /// `"true"`.
    pub(super) identity_only: bool,
    /// `true` when the partition columns differ from the partition columns before the commit, in
    /// name or in order.
    pub(super) partition_columns_changed: bool,
}

/// A `domainMetadata` action of a winning commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DomainChange {
    /// The name of the domain.
    pub(super) domain: String,
    /// `true` when the action removes the domain. `false` when the action sets it.
    pub(super) removed: bool,
}

/// Returns the facts of every winner of `view`, in version order.
///
/// `read_partition_columns` are the partition columns of the snapshot that T read. The first
/// `metaData` of the winners is compared with them, and each later `metaData` with the one before
/// it.
///
/// The plans need the executor capability that [`ConflictView`] describes. Plan execution and
/// decoding errors pass through unchanged. After decoding succeeds, validation checks the winners
/// in version order and reports malformed actions as `InvalidLogSegment`.
///
/// # Errors
///
/// Returns [`KernelError::InvalidLogSegment`] for the first winner, in version order, that Kernel
/// marks as malformed, that has a `metaData` whose schema doesn't parse, a `txn` action without an
/// `appId`, or a `domainMetadata` action without a `domain` or a `removed` flag. Returns an
/// internal error when the rows don't match the winners of `view`.
pub(super) fn read_winner_facts(
    executor: &dyn PlanExecutor,
    view: &ConflictView,
    read_partition_columns: &[String],
) -> KernelResult<Vec<WinnerFacts>> {
    let facts = facts_by_version(executor, view)?;
    let txns = executor
        .execute_plan_into::<Vec<WinnerTxn>>(view.winner_txns().map_err(view_error)?.build()?)?;
    let mut txns = rows_by_version(txns, |row| row.version)?;
    let domains = executor.execute_plan_into::<Vec<WinnerDomain>>(
        view.winner_domains().map_err(view_error)?.build()?,
    )?;
    let mut domains = rows_by_version(domains, |row| row.version)?;
    ensure_winner_versions(&facts, txns.keys().chain(domains.keys()))?;
    let mut partition_columns = read_partition_columns.to_vec();
    let mut winners = Vec::with_capacity(facts.len());
    for (version, fact) in facts {
        if fact.malformed {
            return Err(malformed(
                version,
                "it has no line, or more than one commitInfo, protocol or metaData action",
            ));
        }
        winners.push(WinnerFacts {
            version,
            metadata: metadata_change(version, &fact, &mut partition_columns)?,
            app_ids: app_ids(version, txns.remove(&version).unwrap_or_default())?,
            domains: domain_changes(version, domains.remove(&version).unwrap_or_default())?,
            operation: fact.operation,
            is_blind_append: fact.is_blind_append,
            is_manifest_commit: fact.is_manifest_commit,
            changes_protocol: fact.protocol.is_some(),
        });
    }
    Ok(winners)
}

/// Fails with an internal error when a version of `versions` is not a key of `facts`.
fn ensure_winner_versions<'a>(
    facts: &BTreeMap<Version, transaction::WinnerFacts>,
    mut versions: impl Iterator<Item = &'a Version>,
) -> KernelResult<()> {
    match versions.find(|version| !facts.contains_key(version)) {
        Some(version) => Err(KernelError::internal_error(format!(
            "An action row has version {version}, which is not a winning commit"
        ))),
        None => Ok(()),
    }
}

/// The metadata change of the winner at `version`, compared with `partition_columns`, the
/// partition columns before the winner. Sets `partition_columns` to those of the winner's
/// `metaData`.
fn metadata_change(
    version: Version,
    fact: &transaction::WinnerFacts,
    partition_columns: &mut Vec<String>,
) -> KernelResult<Option<MetadataChange>> {
    let Some(metadata) = &fact.metadata else {
        return Ok(None);
    };
    metadata
        .parse_schema()
        .map_err(|e| malformed(version, format!("its schema doesn't parse: {e}")))?;
    let changed = metadata.partition_columns() != partition_columns.as_slice();
    *partition_columns = metadata.partition_columns().to_vec();
    Ok(Some(MetadataChange {
        identity_only: fact.identity_only == Some(true),
        partition_columns_changed: changed,
    }))
}

/// The app IDs of the `txn` rows of the winner at `version`.
fn app_ids(version: Version, rows: Vec<WinnerTxn>) -> KernelResult<Vec<String>> {
    rows.into_iter()
        .map(|row| {
            row.app_id
                .ok_or_else(|| malformed(version, "a txn action has no appId"))
        })
        .collect()
}

/// The domain changes of the `domainMetadata` rows of the winner at `version`.
fn domain_changes(version: Version, rows: Vec<WinnerDomain>) -> KernelResult<Vec<DomainChange>> {
    rows.into_iter()
        .map(|row| {
            let domain = row
                .domain
                .ok_or_else(|| malformed(version, "a domainMetadata action has no domain"))?;
            let removed = row
                .removed
                .ok_or_else(|| malformed(version, "a domainMetadata action has no removed flag"))?;
            Ok(DomainChange { domain, removed })
        })
        .collect()
}

/// Runs the facts plan of `view` and keys its rows by version. Fails with an internal error unless
/// each winner of `view` has exactly one row.
fn facts_by_version(
    executor: &dyn PlanExecutor,
    view: &ConflictView,
) -> KernelResult<BTreeMap<Version, transaction::WinnerFacts>> {
    let rows = executor.execute_plan_into::<Vec<transaction::WinnerFacts>>(
        view.winner_facts().map_err(view_error)?.build()?,
    )?;
    let mut facts = BTreeMap::new();
    for row in rows {
        let version = winner_version(row.version)?;
        if facts.insert(version, row).is_some() {
            return Err(KernelError::internal_error(format!(
                "The winning commit at version {version} has more than one facts row"
            )));
        }
    }
    let winners = view
        .winners()
        .commits()
        .iter()
        .map(|winner| winner.version());
    if !facts.keys().copied().eq(winners) {
        return Err(KernelError::internal_error(
            "The facts rows don't match the winning commits",
        ));
    }
    Ok(facts)
}

/// Groups `rows` by the winner version that `version_of` returns.
fn rows_by_version<T>(
    rows: Vec<T>,
    version_of: impl Fn(&T) -> i64,
) -> KernelResult<BTreeMap<Version, Vec<T>>> {
    let mut grouped: BTreeMap<Version, Vec<T>> = BTreeMap::new();
    for row in rows {
        let version = winner_version(version_of(&row))?;
        grouped.entry(version).or_default().push(row);
    }
    Ok(grouped)
}

/// Converts a winner version of a plan row. A negative version is an internal error.
fn winner_version(version: i64) -> KernelResult<Version> {
    Version::try_from(version)
        .map_err(|_| KernelError::internal_error(format!("Negative winner version {version}")))
}

fn malformed(version: Version, detail: impl Display) -> KernelError {
    KernelError::InvalidLogSegment(format!(
        "The winning commit at version {version} is malformed: {detail}"
    ))
}
