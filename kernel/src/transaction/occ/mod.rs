//! Conflict detection for a transaction T that lost a commit race.
//!
//! A winner is a commit after T's checked version. The checked version is T's read version on the
//! first check, then the last winner version of the previous check. `detect_conflicts` checks
//! every winner against the winner rules before it checks the winners' file actions against T's
//! reads and removes. So the reported winner can differ from Delta Spark's.
//!
//! Other differences from Delta Spark:
//! - Kernel returns an error for a winner with more than one `commitInfo` action. Delta Spark uses
//!   the first one.
//! - Any winner `protocol` action fails T.
//! - A `metaData` winner fails T unless its `delta.identity.schemaUpdate` tag is exactly `true` and
//!   T changes no metadata.
//! - A row-tracking backfill or unbackfill winner fails a T that rewrites any file.
//! - Detection returns an error, not a conflict, for a T or a winner that Kernel can't check.
//!
//! `detect_conflicts` runs the checks in this order: the input checks on T and on the winner list,
//! the winner facts, the winner rules, the manifest-commit check, the OCC plan, and the
//! row-tracking check. The first check that fails decides the result. So a winner-rule conflict at
//! a later version is reported before an OCC conflict at an earlier one, and a manifest-commit
//! winner fails detection even when an OCC check would fail T.

mod occ_plan;
mod winner_facts;
mod winner_rules;

#[cfg(test)]
mod tests;

pub use occ_plan::OccCheck;
use occ_plan::{first_occ_conflict, occ_plan, select_read_append_versions};
pub(crate) use winner_facts::{WinnerDomain, WinnerFacts, read_winner_facts, read_winner_txn_id};
pub use winner_rules::WinnerRule;
pub(crate) use winner_rules::{
    ensure_no_manifest_commit, ensure_row_tracking_marks, first_winner_conflict,
};

use crate::action_reconciliation::plan::VERSION;
use crate::committer::WinningCommit;
use crate::engine_data::RowVisitor;
use crate::expressions::{MapToStructOptions, PredicateRef, Scalar};
use crate::plans::ir::nodes::ScanFile;
use crate::plans::{Operation, PlanBuilder, PlanResult, ScopedPlanExecutor};
use crate::row_tracking::ROW_TRACKING_DOMAIN_NAME;
use crate::schema::SchemaRef;
use crate::table_properties::IsolationLevel;
use crate::transaction::conflict_view::{ConflictView, TxnFacts};
use crate::{KernelError, KernelResult, Version, version_as_i64};

/// Checks T against its winners, and returns the first conflict, or `None` when T can commit.
///
/// An error means that Kernel couldn't check T against the winners, and the caller must fail T.
/// `ex` must be the scope of `view`, so that the relations that `view` returns are readable.
/// `winning_commits` are the commits of `view`'s winners, in ascending version order.
pub(crate) fn detect_conflicts(
    view: &dyn ConflictView,
    winning_commits: &[WinningCommit],
    ex: &dyn ScopedPlanExecutor,
) -> KernelResult<Option<Conflict>> {
    let winners = view.winner_facts();
    let facts = LoserFacts::from_view(view);
    ensure_supported_loser(&facts)?;
    ensure_winners_follow_checked_version(facts.checked_version, winners)?;
    if winners.is_empty() {
        return Ok(None);
    }
    if let Some(conflict) = first_winner_conflict(winners, &facts) {
        return Ok(Some(conflict));
    }
    ensure_no_manifest_commit(winners)?;
    let read_append_versions = select_read_append_versions(&facts, winners);
    let read_files = view.txn_read_files(ex)?;
    let file_actions = view.txn_file_changes(ex)?;
    let plan = occ_plan(
        &facts,
        winning_commits,
        &read_append_versions,
        &read_files,
        &file_actions,
    )?;
    let violations = ex.execute_op(Operation::QueryPlan(plan))?;
    if let Some(conflict) = first_occ_conflict(violations, winners)? {
        return Ok(Some(conflict));
    }
    ensure_row_tracking_marks(winners)?;
    Ok(None)
}

/// A conflict between T and a winning commit, found by the base OCC checks.
///
/// Read the fields with [`version`](Self::version), [`operation`](Self::operation) and
/// [`kind`](Self::kind).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Conflict {
    version: Version,
    operation: Option<String>,
    kind: ConflictKind,
}

impl Conflict {
    /// The version of the winning commit that conflicts with T.
    pub fn version(&self) -> Version {
        self.version
    }

    /// The `commitInfo.operation` of the winning commit. `None` when the commit has no `commitInfo`
    /// or the `commitInfo` has no `operation`.
    pub fn operation(&self) -> Option<&str> {
        self.operation.as_deref()
    }

    /// The winner rule or file-level check that the winning commit breaks.
    pub fn kind(&self) -> ConflictKind {
        self.kind
    }

    /// The conflict of the file-level check `check` at the winner at `version`. The operation is
    /// that winner's `commitInfo.operation`.
    ///
    /// `version` must be the version of one of `winners`. A caller that gets versions from an
    /// engine checks them against `winners` first.
    pub(crate) fn from_occ_check(
        winners: &[WinnerFacts],
        version: Version,
        check: OccCheck,
    ) -> Self {
        let operation = winners
            .iter()
            .find(|winner| winner.version == version)
            .and_then(|winner| winner.operation.clone());
        Self {
            version,
            operation,
            kind: ConflictKind::Occ(check),
        }
    }

    /// The conflict of `winner`, which breaks `rule`.
    pub(crate) fn from_winner_rule(winner: &WinnerFacts, rule: WinnerRule) -> Self {
        Self {
            version: winner.version,
            operation: winner.operation.clone(),
            kind: ConflictKind::Winner(rule),
        }
    }
}

/// The rule or check that a [`Conflict`] reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConflictKind {
    /// The winner breaks a winner rule. Kernel checks the winner rules before the file-level
    /// checks.
    Winner(WinnerRule),
    /// The winner's file changes break a file-level check.
    Occ(OccCheck),
}

/// The facts about T that conflict detection needs.
///
/// Only `checked_version` changes between checks. T is never a row-tracking backfill or
/// unbackfill and never drops a feature: Kernel reserves those operation names.
#[derive(Debug, Clone)]
pub(crate) struct LoserFacts {
    /// T's read version on the first check, then the last winner version of the previous check.
    pub(crate) checked_version: Version,
    /// The table's `delta.isolationLevel`, or Serializable when the property is unset.
    ///
    /// Compare the value case-insensitively, and fail T when it matches no level.
    pub(crate) isolation_level: IsolationLevel,
    /// T writes a top-level `checkpoint` action, as an adaptiveMetadata manifest commit does.
    pub(crate) is_manifest_commit: bool,
    /// At least one of T's file actions has `dataChange=true`.
    pub(crate) has_data_change: bool,
    /// T's operation changes data, like Delta Spark's `DeltaOperations.Operation.changesData`.
    pub(crate) operation_changes_data: bool,
    /// T writes a `metaData` action.
    pub(crate) changes_metadata: bool,
    /// T writes an action other than a file action, `metaData`, `domainMetadata` or `commitInfo`,
    /// such as `protocol` or `txn`.
    ///
    /// Count `cdc` as a file action.
    pub(crate) has_other_actions: bool,
    /// T removes a file, updates a deletion vector or adds a file again.
    ///
    /// Derive it from T's staged actions. It must be true when `file_actions` holds a remove.
    pub(crate) rewrites_files: bool,
    /// The domains that T writes, including removal tombstones.
    pub(crate) written_domains: Vec<String>,
    /// The app IDs whose `txn` version T read.
    ///
    /// Include every app ID that T writes in a `txn` action: a writer reads the version first.
    pub(crate) read_app_ids: Vec<String>,
    pub(crate) read_scope: ReadScope,
}

impl LoserFacts {
    /// Derives the facts that the checks read from the facts of T and its read scope.
    fn new(txn: &TxnFacts, read_scope: ReadScope) -> Self {
        Self {
            checked_version: txn.snapshot_version(),
            isolation_level: txn.isolation_level(),
            is_manifest_commit: txn.is_manifest_commit(),
            has_data_change: txn.data_change() && (txn.stages_adds() || txn.rewrites_files()),
            operation_changes_data: txn.operation_changes_data(),
            changes_metadata: txn.changes_metadata(),
            has_other_actions: txn.changes_protocol() || !txn.app_ids().is_empty(),
            rewrites_files: txn.rewrites_files(),
            written_domains: Vec::from_iter(
                txn.domain_changes()
                    .iter()
                    .map(|change| change.domain().to_string()),
            ),
            read_app_ids: txn.app_ids().to_vec(),
            read_scope,
        }
    }

    /// Derives the facts of T from `view`.
    fn from_view(view: &dyn ConflictView) -> Self {
        Self::new(view.txn(), read_scope(view.txn()))
    }

    fn written_domains_except_row_tracking(&self) -> impl Iterator<Item = &str> {
        self.written_domains
            .iter()
            .map(String::as_str)
            .filter(|domain| *domain != ROW_TRACKING_DOMAIN_NAME)
    }
}

/// The part of the table that T read.
#[derive(Debug, Clone)]
pub(crate) enum ReadScope {
    /// Any winner add or remove can conflict with T.
    WholeTable,
    /// T read files or a read predicate.
    Files {
        /// The logical partition schema of T.
        partition_schema: SchemaRef,
        /// Always `None` on this path, which matches every winner add.
        partition_predicate: Option<PredicateRef>,
        /// The default options, because TxnFacts holds no scan time zone.
        map_to_struct_options: MapToStructOptions,
    },
    /// T ran no scan, for example a blind append. `read_app_ids` still applies.
    Nothing,
}

impl ReadScope {
    fn is_nothing(&self) -> bool {
        matches!(self, ReadScope::Nothing)
    }
}

/// A JSON scan of the winners' commit files. Each winner's `constants` fill the columns
/// `constant_names` of `schema`, after `VERSION`, which holds the winner version. The `constants`
/// must match `constant_names` in count and order.
pub(crate) fn scan_winners_with_constants<'a>(
    winners: impl IntoIterator<Item = (&'a WinningCommit, Vec<Scalar>)>,
    constant_names: &[&str],
    schema: SchemaRef,
) -> KernelResult<PlanBuilder> {
    let files = winners
        .into_iter()
        .map(|(winner, constants)| {
            if constants.len() != constant_names.len() {
                return Err(KernelError::internal_error(format!(
                    "Winner {} has {} file constants, but the scan names {}",
                    winner.version,
                    constants.len(),
                    constant_names.len()
                )));
            }
            let mut file_constants: Vec<Scalar> = vec![version_as_i64(winner.version)?.into()];
            file_constants.extend(constants);
            Ok(ScanFile {
                meta: winner.log_path.file_meta().clone(),
                file_constants,
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let names: Vec<&str> = std::iter::once(VERSION)
        .chain(constant_names.iter().copied())
        .collect();
    PlanBuilder::scan_json(files, &names, schema)
}

/// Returns the part of the table that T read, from the facts of T.
///
/// A read predicate counts as a read, with or without read files.
///
/// The partition predicate is `None`, so the view path checks every winner add.
fn read_scope(txn: &TxnFacts) -> ReadScope {
    if txn.reads_whole_table() {
        return ReadScope::WholeTable;
    }
    if !txn.has_read_files() && txn.read_predicate().is_none() {
        return ReadScope::Nothing;
    }
    ReadScope::Files {
        partition_schema: txn.logical_partition_schema().clone(),
        partition_predicate: None,
        map_to_struct_options: MapToStructOptions::default(),
    }
}

/// Rejects a T that Kernel can't check, or that read nothing but rewrites files.
///
/// Delta Spark doesn't let a writer set SnapshotIsolation as the table level. Kernel can't check T
/// at that level. A manifest commit's `checkpoint` restates all txns and domains, so a retry would
/// drop a winner's changes.
fn ensure_supported_loser(facts: &LoserFacts) -> KernelResult<()> {
    if facts.isolation_level == IsolationLevel::SnapshotIsolation {
        return Err(KernelError::unsupported(
            "Conflict detection does not support the table isolation level SnapshotIsolation",
        ));
    }
    if facts.is_manifest_commit {
        return Err(KernelError::unsupported(
            "Conflict detection does not support a transaction that writes a manifest commit",
        ));
    }
    if facts.read_scope.is_nothing() && facts.rewrites_files {
        return Err(KernelError::invalid_transaction_state(
            "A transaction that removes or re-adds files must pass the files that it read",
        ));
    }
    Ok(())
}

fn ensure_winners_follow_checked_version(
    checked_version: Version,
    winners: &[WinnerFacts],
) -> KernelResult<()> {
    let follows_checked_version = winners
        .iter()
        .zip(1..)
        .all(|(winner, offset)| checked_version.checked_add(offset) == Some(winner.version));
    if !follows_checked_version {
        let versions = Vec::from_iter(winners.iter().map(|winner| winner.version));
        return Err(KernelError::internal_error(format!(
            "Winning commits {versions:?} must start at checked version {checked_version} + 1 with \
             no version gap",
        )));
    }
    Ok(())
}

/// A JSON scan of the winners' commit files, with each row's winner version in `VERSION`.
fn scan_winners<'a>(
    winners: impl IntoIterator<Item = &'a WinningCommit>,
    schema: SchemaRef,
) -> KernelResult<PlanBuilder> {
    scan_winners_with_constants(
        winners.into_iter().map(|winner| (winner, Vec::new())),
        &[],
        schema,
    )
}

fn winner_versions(winners: &[WinningCommit]) -> Vec<Version> {
    Vec::from_iter(winners.iter().map(|winner| winner.version))
}

fn visit_batches<V: RowVisitor + Default>(result: PlanResult) -> KernelResult<V> {
    let mut visitor = V::default();
    for batch in result.into_data()? {
        visitor.visit_rows_of(batch?.as_ref())?;
    }
    Ok(visitor)
}

fn to_version(version: i64) -> KernelResult<Version> {
    Version::try_from(version)
        .map_err(|_| KernelError::internal_error(format!("Negative winner version {version}")))
}
