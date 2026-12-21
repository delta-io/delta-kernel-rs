//! The incremental CRC aggregates the commit files after a base CRC in four branches over one
//! scan:
//!
//! - **Commits:** each commit's `commitInfo` operation and its number of file actions, grouped by
//!   version.
//! - **File statistics:** the adds and removes, without the ones their commit's file statistics
//!   policy skips (the adds of operations that only re-add files, the removes of deletion vector
//!   tombstones), grouped by kind and file-size bin on one branch and by kind and deleted-record
//!   bin on another. An anti join against the skipped `(version, kind)` pairs of the commits branch
//!   drops them, so the rows don't depend on the number of commits.
//! - **Lists:** the transactions and domains, each with its commit version, in one aggregate
//!   without grouping keys.
//!
//! Like log replay, it trusts that every remove names a live file with its size. A commit with
//! file actions and an operation without a known file statistics policy, or without a
//! `commitInfo`, makes the file statistics indeterminate, as in log replay. Transactions and
//! domains are merged by commit version, including tombstones.
//!
//! The plan collects no files, so the CRC has `allFiles` only when the table has no files.

use std::collections::HashMap;
use std::sync::LazyLock;

use super::common::{
    DV_CARDINALITY, FILES, KIND, OUTPUT, file_stats_branches, histogram, invalid_file, is_kind,
    kind, list_branch, onto, size_boundaries,
};
use super::plan_result::{self, Entries, PlanRows, file_stats_delta};
use super::{CrcLimits, CrcTarget, all_files};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::fields::{APP_ID, CARDINALITY, DELETION_VECTOR, DOMAIN, OPERATION, PATH, SIZE};
use crate::actions::{
    ADD_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_FIELD, DOMAIN_METADATA_NAME, REMOVE_NAME,
    SET_TRANSACTION_FIELD, SET_TRANSACTION_NAME,
};
use crate::crc::file_stats::{FileStatsPolicy, IGNORE_ADDS_OPERATIONS, IGNORE_REMOVES_OPERATIONS};
use crate::crc::{Crc, CrcDelta, deletion_vectors_readable, retains_set_transactions};
use crate::expressions::{Expression as Expr, Predicate, Scalar, col, column_name, lit, null_lit};
use crate::path::ParsedLogPath;
use crate::plans::ir::nodes::{Agg, ScanFile};
use crate::plans::{Plan, PlanBuilder, PlanExecutor};
use crate::schema::{DataType, SchemaRef, StructField, ToSchema as _, schema, schema_ref};
use crate::{KernelError, KernelResult, Version};

const FILE_ACTION: &str = "fileAction";
const SKIPPED_KIND: &str = "skippedKind";

static TAIL_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    schema_ref! {
        (file_action_field(ADD_NAME)),
        (file_action_field(REMOVE_NAME)),
        (&SET_TRANSACTION_FIELD),
        (&DOMAIN_METADATA_FIELD),
        nullable COMMIT_INFO_NAME: { nullable OPERATION: STRING },
        nullable VERSION: LONG,
    }
});

static SKIPPED_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    schema_ref! {
        nullable VERSION: LONG,
        nullable SKIPPED_KIND: LONG,
    }
});

/// The plan that aggregates `commits`, the commit files right after `base`, in ascending order
/// without gaps.
pub(crate) fn plan(
    base: &Crc,
    commits: &[ParsedLogPath],
    limits: &CrcLimits,
) -> KernelResult<Plan> {
    validate_commits(base.version, commits)?;
    let files = commits
        .iter()
        .map(|commit| {
            Ok(ScanFile {
                meta: commit.location.clone(),
                file_constants: vec![Scalar::Long(commit.version_as_i64()?)],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let rows = PlanBuilder::scan_json(files, &[VERSION], TAIL_SCHEMA.clone())?
        .project_patch(|patch| {
            let file_action = Expr::case_when(
                [(
                    Predicate::or(
                        col!(ADD_NAME, PATH).is_not_null(),
                        col!(REMOVE_NAME, PATH).is_not_null(),
                    ),
                    lit(1i64),
                )],
                null_lit(DataType::LONG),
            );
            patch
                .append(StructField::nullable(KIND, DataType::LONG), action_kind())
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
                )
                .append(
                    StructField::nullable(OPERATION, DataType::STRING),
                    col!(COMMIT_INFO_NAME, OPERATION),
                )
                .append(
                    StructField::nullable(FILE_ACTION, DataType::LONG),
                    file_action,
                )
        })?
        .filter(col!(KIND).is_not_null())?;
    // TODO: Cache each commit file's operation, keyed by its path, and filter the skipped actions
    // of cached commits before the anti join.
    let commit_rows = rows
        .clone()
        .filter(is_kind(&[kind::ADD, kind::REMOVE, kind::COMMIT]))?
        .aggregate_by([column_name!(VERSION)], |aggregate| {
            aggregate
                .first_non_null(column_name!(OPERATION))
                .aggregate_as(Agg::count(column_name!(FILE_ACTION)), FILES)
        })?;
    let skipped = PlanBuilder::union_all([
        skipped_kind(&commit_rows, IGNORE_ADDS_OPERATIONS, kind::ADD)?,
        skipped_kind(&commit_rows, IGNORE_REMOVES_OPERATIONS, kind::REMOVE)?,
    ])?;
    let counted = rows
        .clone()
        .filter(is_kind(&[kind::ADD, kind::REMOVE]))?
        .anti_join(
            skipped,
            [column_name!(VERSION), column_name!(KIND)],
            [column_name!(VERSION), column_name!(SKIPPED_KIND)],
        )?;
    let [sizes, deletion_vectors] =
        file_stats_branches(counted, &size_boundaries(base), None, &OUTPUT, &[])?;
    let lists = list_branch(rows, true, limits)?;
    PlanBuilder::union_all([
        sizes,
        deletion_vectors,
        onto(commit_rows, &OUTPUT, &[(KIND, lit(kind::COMMIT))])?,
        onto(lists, &OUTPUT, &[(KIND, lit(kind::LISTS))])?,
    ])?
    .build()
}

/// The `(version, kind)` pairs whose file actions the commits with one of `operations` skip.
fn skipped_kind(
    commit_rows: &PlanBuilder,
    operations: &[&str],
    skipped: i64,
) -> KernelResult<PlanBuilder> {
    commit_rows
        .clone()
        .filter(is_one_of(&col!(OPERATION), operations))?
        .project(
            Expr::struct_from([col!(VERSION), lit(skipped)]),
            SKIPPED_SCHEMA.clone(),
        )
}

/// Advances `base` to `target` over `commits`: runs [`plan`] on `executor`, builds the delta with
/// [`into_crc_delta`] and applies it.
pub(crate) fn build_crc(
    executor: &dyn PlanExecutor,
    base: &Crc,
    target: CrcTarget,
    commits: &[ParsedLogPath],
    limits: &CrcLimits,
) -> KernelResult<Crc> {
    if commits.last().map(|commit| commit.version) != Some(target.version) {
        return Err(KernelError::internal_error(format!(
            "the incremental CRC's commits don't end at version {}",
            target.version
        )));
    }
    check_timestamp_order(base, &target)?;
    let rows = plan_result::execute(executor, plan(base, commits, limits)?, limits)?;
    let version = target.version;
    let delta = into_crc_delta(rows, base, target)?;
    let mut crc = base.clone().apply(delta, version);
    limits.apply(&mut crc);
    all_files::attach(&mut crc, None);
    Ok(crc)
}

/// Each commit's in-commit timestamp is later than the previous one's, so a base that isn't
/// earlier than the target belongs to another history or is corrupt.
pub(super) fn check_timestamp_order(base: &Crc, target: &CrcTarget) -> KernelResult<()> {
    if let (Some(base_ict), Some(target_ict)) =
        (base.in_commit_timestamp_opt, target.in_commit_timestamp)
        && target_ict <= base_ict
    {
        return Err(KernelError::generic(format!(
            "the base CRC's inCommitTimestamp {base_ict} at version {} is not before {target_ict} \
             at version {}",
            base.version, target.version
        )));
    }
    Ok(())
}

/// The [`CrcDelta`] of the commits after `base`, ending at `target`.
///
/// Fails on a counted file action with a negative size or DV cardinality and on a counted add
/// without a size. A remove without a size, or a commit with file actions and an operation without
/// a known policy, makes the delta not incremental-safe; the file statistics rows aren't checked
/// then.
fn into_crc_delta(
    PlanRows {
        rows,
        txns,
        domains,
        ..
    }: PlanRows,
    base: &Crc,
    target: CrcTarget,
) -> KernelResult<CrcDelta> {
    let mut unsupported: Vec<(Version, Option<String>)> = vec![];
    for row in rows.iter().filter(|row| row.kind == Some(kind::COMMIT)) {
        let policy = row
            .operation
            .as_deref()
            .map_or(FileStatsPolicy::Unsupported, FileStatsPolicy::for_operation);
        if row.files.unwrap_or(0) > 0 && matches!(policy, FileStatsPolicy::Unsupported) {
            unsupported.push((row.commit_version()?, row.operation.clone()));
        }
    }
    unsupported.sort();
    let mut safe = unsupported.is_empty();
    let unsupported_operation = unsupported.into_iter().find_map(|(_, operation)| operation);
    let mut invalid_file_stats = None;
    let (mut added, mut removed) = (vec![], vec![]);
    for row in rows {
        let Some(kind @ (kind::ADD | kind::REMOVE)) = row.kind else {
            continue;
        };
        if !safe {
            break;
        }
        // Each row is a bin of one histogram.
        let size_bin = row.histogram != Some(histogram::DV);
        if (size_bin && row.size_bucket == Some(-1)) || (!size_bin && row.dv_bucket == Some(-1)) {
            return Err(invalid_file());
        }
        if size_bin && row.size_bucket.is_none() {
            if kind == kind::ADD {
                return Err(invalid_file());
            }
            // Only a remove may omit its size, which leaves the file statistics indeterminate.
            safe = false;
            invalid_file_stats = Some("a remove has no size".to_owned());
            continue;
        }
        if kind == kind::ADD {
            added.push(row);
        } else {
            removed.push(row);
        }
    }
    let base_boundaries = base
        .file_stats()
        .and_then(|stats| stats.file_size_histogram())
        .map(|histogram| histogram.sorted_bin_boundaries());
    let mut file_stats = file_stats_delta(&added, &removed, base_boundaries)?;
    if !tracks_base_dv_stats(base, &target) {
        file_stats.deletion_vector_stats = None;
    }
    // As in Delta, a retention duration at the base or the target stops tracking transactions.
    let retains_txns =
        retains_set_transactions(&base.metadata) || retains_set_transactions(&target.metadata);
    let set_transactions = newest_per_key(txns, |txn| txn.app_id.clone()).filter(|_| !retains_txns);
    let domain_metadata = newest_per_key(domains, |domain| domain.domain().to_owned());
    Ok(CrcDelta {
        file_stats,
        set_transactions_unknown: set_transactions.is_none(),
        set_transactions: set_transactions.unwrap_or_default(),
        domain_metadata_unknown: domain_metadata.is_none(),
        domain_metadata: domain_metadata.unwrap_or_default(),
        is_incremental_safe: safe,
        unsupported_operation,
        invalid_file_stats,
        ..target.into_delta()
    })
}

/// Checks that `commits` start right after `base_version` and have no gaps.
fn validate_commits(base_version: Version, commits: &[ParsedLogPath]) -> KernelResult<()> {
    if commits.is_empty() {
        return Err(KernelError::ChecksumWriteUnsupported(format!(
            "Cannot advance the CRC at version {base_version}: no commits after it"
        )));
    }
    for (expected, commit) in (base_version + 1..).zip(commits) {
        if commit.version != expected {
            return Err(KernelError::ChecksumWriteUnsupported(format!(
                "Cannot advance the CRC at version {base_version}: expected commit {expected}, \
                 got {}",
                commit.version
            )));
        }
    }
    Ok(())
}

fn file_action_field(name: &str) -> StructField {
    StructField::nullable(
        name,
        schema! {
            nullable PATH: STRING,
            nullable SIZE: LONG,
            nullable DELETION_VECTOR: (DeletionVectorDescriptor::to_schema()),
        },
    )
}

fn action_kind() -> Expr {
    Expr::case_when(
        [
            (col!(ADD_NAME, PATH).is_not_null(), lit(kind::ADD)),
            (col!(REMOVE_NAME, PATH).is_not_null(), lit(kind::REMOVE)),
            (
                col!(COMMIT_INFO_NAME, OPERATION).is_not_null(),
                lit(kind::COMMIT),
            ),
            (
                col!(SET_TRANSACTION_NAME, APP_ID).is_not_null(),
                lit(kind::TXN),
            ),
            (
                col!(DOMAIN_METADATA_NAME, DOMAIN).is_not_null(),
                lit(kind::DOMAIN),
            ),
        ],
        null_lit(DataType::LONG),
    )
}

/// A truncated group or two actions for a key in the same commit leaves the field unknown.
fn newest_per_key<T>(
    entries: Entries<T>,
    key: impl Fn(&T) -> String,
) -> Option<HashMap<String, T>> {
    if entries.dropped {
        return None;
    }
    let mut newest = HashMap::new();
    for (version, action) in entries.entries {
        let version = version?;
        let key = key(&action);
        if let Some((prior, _)) = newest.get(&key) {
            if *prior == version {
                return None;
            }
            if *prior > version {
                continue;
            }
        }
        newest.insert(key, (version, action));
    }
    Some(
        newest
            .into_iter()
            .map(|(key, (_, action))| (key, action))
            .collect(),
    )
}

/// Whether `value` equals one of `options`. An empty list matches nothing.
fn is_one_of(value: &Expr, options: &[&str]) -> Predicate {
    Predicate::or_from(options.iter().map(|option| value.clone().eq(lit(*option))))
}

/// Whether the delta advances DV statistics: when the table can hold deletion vectors at `target`
/// and `base` has any DV statistics for [`Crc::apply`] to advance.
pub(super) fn tracks_base_dv_stats(base: &Crc, target: &CrcTarget) -> bool {
    deletion_vectors_readable(&target.protocol, &target.metadata)
        && (base.num_deletion_vectors_opt.is_some()
            || base.num_deleted_records_opt.is_some()
            || base.deleted_record_counts_histogram_opt.is_some())
}
