//! The CRC after a declarative commit, from the actions it committed.
//!
//! A declarative commit hands its file actions to the engine as a relation, so Kernel only knows
//! their statistics after a plan aggregates them. The commit itself doesn't run that plan: it
//! keeps the relation and the rest of its CRC changes, the transactions, domains, protocol,
//! metadata and in-commit timestamp it wrote, and
//! [`CommittedTransaction::incremental_crc_over_committed_actions`] advances the CRC at the
//! previous version with them on request.
//!
//! The plan groups the adds and removes by kind and file-size bin, and separately by kind and
//! deleted-record bin, so it returns at most 2 × (97 + 12) = 218 rows. When the base CRC has
//! `allFiles`, the deleted-record aggregate also collects the added files and removed file keys,
//! and Kernel replays them over the base's files (see the `all_files` module).
//!
//! [`CommittedTransaction::incremental_crc_over_committed_actions`]:
//!     crate::transaction::CommittedTransaction::incremental_crc_over_committed_actions

use super::all_files::{self, removed_file_entry};
use super::common::{
    DV_CARDINALITY, KIND, OUTPUT, OUTPUT_WITH_FILES, append_file_entries, file_stats_branches,
    invalid_file, kind, size_boundaries,
};
use super::plan_result::{self, PlanRows, file_stats_delta};
use super::{CrcLimits, default_size_boundaries};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::fields::{CARDINALITY, DELETION_VECTOR, PATH, SIZE};
use crate::actions::{ADD_NAME, Add, REMOVE_NAME};
use crate::crc::{Crc, CrcDelta};
use crate::expressions::{Expression as Expr, col, lit, null_lit};
use crate::plans::{Plan, PlanBuilder, PlanExecutor, RelationRef};
use crate::schema::{DataType, StructField};
use crate::{KernelError, KernelResult, Version, version_as_i64};

/// What a declarative commit keeps to compute its CRC later.
#[derive(Debug)]
pub(crate) struct CommittedActions {
    pub(crate) version: Version,
    /// The committed actions other than `commitInfo`, in the commit schema, if any.
    pub(crate) actions: Option<RelationRef>,
    /// The commit's CRC changes, without file statistics.
    pub(crate) delta: CrcDelta,
}

/// The plan that aggregates `actions` into the bins of the file-size histogram over
/// `size_boundaries` and of the deleted-record histogram, by kind. With `all_files_limit`, it also
/// collects the added files and removed file keys.
pub(crate) fn plan(
    actions: &RelationRef,
    version: Version,
    size_boundaries: &[i64],
    all_files_limit: Option<usize>,
) -> KernelResult<Plan> {
    let kind = Expr::case_when(
        [
            (col!(ADD_NAME, PATH).is_not_null(), lit(kind::ADD)),
            (col!(REMOVE_NAME, PATH).is_not_null(), lit(kind::REMOVE)),
        ],
        null_lit(DataType::LONG),
    );
    let files = PlanBuilder::relation_source(actions.clone())
        .project_patch(|patch| {
            let patch = patch
                .append(StructField::nullable(KIND, DataType::LONG), kind)
                .append(
                    StructField::nullable(SIZE, DataType::LONG),
                    Expr::coalesce([col!(ADD_NAME, SIZE), col!(REMOVE_NAME, SIZE)]),
                )
                .append(
                    StructField::nullable(DV_CARDINALITY, DataType::LONG),
                    Expr::coalesce([
                        col!(ADD_NAME, DELETION_VECTOR, CARDINALITY),
                        col!(REMOVE_NAME, DELETION_VECTOR, CARDINALITY),
                    ]),
                );
            if all_files_limit.is_some() {
                let removed = removed_file_entry(col!(REMOVE_NAME, PATH).is_not_null());
                append_file_entries(patch, removed)
            } else {
                patch
            }
        })?
        .filter(col!(KIND).is_not_null())?;
    let output = if all_files_limit.is_some() {
        &OUTPUT_WITH_FILES
    } else {
        &OUTPUT
    };
    // The collected files replay in commit order, so they carry the commit's version.
    let [sizes, deletion_vectors] = file_stats_branches(
        files,
        size_boundaries,
        all_files_limit,
        output,
        &[(VERSION, lit(version_as_i64(version)?))],
    )?;
    PlanBuilder::union_all([sizes, deletion_vectors])?.build()
}

/// The CRC at `committed.version`: `base`, the CRC at the version before, advanced over the
/// committed actions with [`plan`] on `executor`. `base` is `None` only for the commit that
/// created the table. Every add and remove counts: the committing transaction decides whether
/// its operation is incremental-safe. Fails on a file action with a missing or negative size or a
/// negative DV cardinality.
pub(crate) fn build_crc(
    executor: &dyn PlanExecutor,
    committed: &CommittedActions,
    base: Option<&Crc>,
    limits: &CrcLimits,
) -> KernelResult<Crc> {
    let version = committed.version;
    match base {
        Some(base) if base.version.checked_add(1) != Some(version) => {
            return Err(KernelError::ChecksumWriteUnsupported(format!(
                "Cannot advance the CRC at version {} over the commit at version {version}",
                base.version
            )));
        }
        None if version != 0 => {
            return Err(KernelError::ChecksumWriteUnsupported(format!(
                "The commit at version {version} needs the CRC at version {}",
                version - 1
            )));
        }
        _ => {}
    }
    let delta = committed.delta.clone();
    if let (Some(base_ict), Some(ict)) = (
        base.and_then(|base| base.in_commit_timestamp_opt),
        delta.in_commit_timestamp,
    ) && ict <= base_ict
    {
        return Err(KernelError::generic(format!(
            "the base CRC's inCommitTimestamp {base_ict} is not before {ict} at version {version}"
        )));
    }
    let base_files = base_files(base, &delta, limits);
    let boundaries = base.map_or_else(default_size_boundaries, size_boundaries);
    let rows = match &committed.actions {
        Some(actions) => {
            let limit = base_files.is_some().then_some(limits.all_files);
            plan_result::execute(
                executor,
                plan(actions, version, &boundaries, limit)?,
                limits,
            )?
        }
        None => PlanRows {
            files: base_files.is_some().then(Default::default),
            ..Default::default()
        },
    };
    let (mut added, mut removed) = (vec![], vec![]);
    for row in rows.rows {
        if row.invalid_file_stats().is_some() {
            return Err(invalid_file());
        }
        match row.kind {
            Some(kind::ADD) => added.push(row),
            Some(kind::REMOVE) => removed.push(row),
            _ => {}
        }
    }
    let delta = CrcDelta {
        file_stats: file_stats_delta(&added, &removed, Some(&boundaries))?,
        ..delta
    };
    let mut crc = match base {
        Some(base) => base.clone().apply(delta, version),
        None => delta
            .into_complete_crc(version)
            .ok_or_else(|| KernelError::internal_error("Missing CRC protocol or metadata"))?,
    };
    limits.apply(&mut crc);
    let all_files = base_files
        .zip(rows.files)
        .and_then(|(base_files, files)| all_files::replay(base_files, files, limits.all_files));
    all_files::attach(&mut crc, all_files);
    Ok(crc)
}

/// The files to replay the commit over: `base`'s `allFiles`, or none for a new table, when the
/// table at the commit may carry them.
fn base_files<'a>(
    base: Option<&'a Crc>,
    delta: &CrcDelta,
    limits: &CrcLimits,
) -> Option<&'a [Add]> {
    match base {
        Some(base) => {
            let protocol = delta.protocol.as_ref().unwrap_or(&base.protocol);
            let metadata = delta.metadata.as_ref().unwrap_or(&base.metadata);
            base.all_files
                .as_deref()
                .filter(|_| all_files::advances(base, protocol, metadata, limits))
        }
        None => {
            let (protocol, metadata) = (delta.protocol.as_ref()?, delta.metadata.as_ref()?);
            all_files::supported(protocol, metadata).then_some(&[])
        }
    }
}
