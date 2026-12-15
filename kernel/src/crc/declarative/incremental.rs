//! The incremental CRC aggregates file actions after a base CRC by commit and histogram bin.
//!
//! The plan reads the commits in one scan and one aggregate without joins. Each commit's
//! `commitInfo` operation is a row of its own, so
//! [`into_crc_delta`] applies each commit's file statistics policy as Kernel's log replay does: it
//! skips the adds of operations that only re-add files and the removes of deletion vector
//! tombstones.
//! Like log replay, it trusts that every remove names a live file with its size.
//!
//! A commit with file actions and an operation without a known file statistics policy, or without
//! a `commitInfo`, makes the file statistics indeterminate, as in log replay. Transactions and
//! domains are merged by commit version, including tombstones.
//!
//! When the base CRC has `allFiles`, [`all_files::replay`] also advances its files using
//! the collected adds and remove keys, irrespective of file statistics policies.
//!
//! [`commit_file_stats`] aggregates a declarative commit's own file actions the same way.

use std::collections::HashMap;
use std::sync::LazyLock;

use super::all_files::{self, removed_file_entry};
use super::common::{
    DV_BUCKET, DV_CARDINALITY, KIND, SIZE_BUCKET, append_buckets, append_file_entries,
    crc_aggregates, file_aggregates, kind,
};
use super::plan_result::{self, DeclarativeCrcPlanResult, Entries, PlanRows, file_stats_delta};
use super::{CrcLimits, CrcTarget, default_size_boundaries};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::fields::{APP_ID, CARDINALITY, DELETION_VECTOR, DOMAIN, OPERATION, PATH, SIZE};
use crate::actions::{
    ADD_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_FIELD, DOMAIN_METADATA_NAME, Metadata, Protocol,
    REMOVE_NAME, SET_TRANSACTION_FIELD, SET_TRANSACTION_NAME,
};
use crate::crc::file_stats::{
    APPLY_ALL_OPERATIONS, FileStatsPolicy, IGNORE_ADDS_OPERATIONS, IGNORE_REMOVES_OPERATIONS,
};
use crate::crc::{Crc, CrcDelta, FileStatsDelta, tracks_dv_stats};
use crate::expressions::{Expression as Expr, Predicate, Scalar, col, column_name, lit, null_lit};
use crate::path::ParsedLogPath;
use crate::plans::ir::nodes::{RelationRef, ScanFile};
use crate::plans::{Plan, PlanBuilder, PlanExecutor, PlanExecutorExt};
use crate::schema::{DataType, SchemaRef, StructField, ToSchema as _, schema, schema_ref};
use crate::{KernelError, KernelResult, Version};

static TAIL_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| tail_schema(file_action_field(ADD_NAME)));
static TAIL_SCHEMA_WITH_ADDS: LazyLock<SchemaRef> =
    LazyLock::new(|| tail_schema(all_files::ADD_READ_FIELD.clone()));

/// The plan that aggregates `commits`, the commit files right after `base`, in ascending order
/// without gaps.
pub(crate) fn plan(
    base: &Crc,
    target: (&Protocol, &Metadata),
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
    // TODO: Cache each commit file's operation, keyed by its path, filled by `commit_policies`
    // and by Kernel's own commits. For cached commits, drop the ignored adds and removes with
    // `version IN (...)` filters before aggregation, and group them by a NULL version so the
    // output stays bounded. Skip a cached commit's file when nothing in it counts.
    let (protocol, metadata) = target;
    let collect_files = all_files::incremental_plan_collects(base, protocol, metadata, limits);
    let schema = if collect_files {
        TAIL_SCHEMA_WITH_ADDS.clone()
    } else {
        TAIL_SCHEMA.clone()
    };
    aggregate_actions(
        PlanBuilder::scan_json(files, &[VERSION], schema)?,
        &size_boundaries(base),
        Some(limits),
        collect_files,
    )
}

fn aggregate_actions(
    actions: PlanBuilder,
    boundaries: &[i64],
    limits: Option<&CrcLimits>,
    collect_files: bool,
) -> KernelResult<Plan> {
    let operation = match limits {
        Some(_) => col!(COMMIT_INFO_NAME, OPERATION),
        None => null_lit(DataType::STRING),
    };
    actions
        .project_patch(|patch| {
            let patch = patch
                .append(
                    StructField::nullable(KIND, DataType::LONG),
                    action_kind(&operation, limits.is_some()),
                )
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
                    operation,
                );
            if collect_files {
                let removed = removed_file_entry(col!(REMOVE_NAME, PATH).is_not_null());
                append_file_entries(patch, removed)
            } else if limits.is_some() {
                patch
            } else {
                patch.append(
                    StructField::nullable(VERSION, DataType::LONG),
                    null_lit(DataType::LONG),
                )
            }
        })?
        .filter(col!(KIND).is_not_null())?
        .project_patch(|patch| append_buckets(patch, boundaries))?
        .aggregate_by(
            [
                column_name!(KIND),
                column_name!(SIZE_BUCKET),
                column_name!(DV_BUCKET),
                column_name!(VERSION),
            ],
            |aggregate| match limits {
                Some(limits) => crc_aggregates(aggregate, limits, collect_files),
                None => file_aggregates(aggregate),
            },
        )?
        .build()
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
    let plan = plan(base, (&target.protocol, &target.metadata), commits, limits)?;
    let mut rows = plan_result::execute(executor, plan)?;
    let files = rows.files.take();
    let version = target.version;
    let delta = into_crc_delta(rows, base, target)?;
    let mut crc = base.clone().apply(delta, version);
    limits.apply(&mut crc);
    let all_files = base
        .all_files
        .as_deref()
        .zip(files)
        .and_then(|(base_files, files)| all_files::replay(base_files, files, limits.all_files));
    all_files::attach(&mut crc, all_files);
    Ok(crc)
}

/// The [`CrcDelta`] of the commits after `base`, ending at `target`.
///
/// Fails on a file action with a negative size or DV cardinality and on an add without a size. A
/// remove without a size, or an operation without a known policy, makes the delta not
/// incremental-safe.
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
    let mut safe = true;
    let mut unsupported_operation = None;
    let mut invalid_file_stats = None;
    let policies = commit_policies(&rows)?;
    let (mut added, mut removed) = (vec![], vec![]);
    for row in rows {
        let Some(kind @ (kind::ADD | kind::REMOVE)) = row.kind else {
            continue;
        };
        let version = row.commit_version()?;
        let (policy, operation) = policies.get(&version).map_or(
            (FileStatsPolicy::Unsupported, None),
            |(policy, operation)| (*policy, operation.as_deref()),
        );
        match policy {
            FileStatsPolicy::IgnoreAdds if kind == kind::ADD => continue,
            FileStatsPolicy::IgnoreRemoves if kind == kind::REMOVE => continue,
            FileStatsPolicy::Unsupported => {
                safe = false;
                if unsupported_operation.is_none() {
                    unsupported_operation = operation.map(str::to_owned);
                }
                continue;
            }
            FileStatsPolicy::ApplyAll
            | FileStatsPolicy::IgnoreAdds
            | FileStatsPolicy::IgnoreRemoves => {}
        }
        if row.size_bucket == Some(-1) || row.dv_bucket == Some(-1) {
            return Err(invalid_file());
        }
        if row.size_bucket.is_none() {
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
    let retains_txns = target
        .metadata
        .parse_table_properties()
        .set_transaction_retention_duration
        .is_some();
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

/// The file statistics of a declarative commit's `actions`, in the commit schema, with a net
/// histogram over `bin_boundaries` when given. Every add and remove counts: the committing
/// transaction decides whether its operation is incremental-safe. Fails on a file action with a
/// missing or negative size or a negative DV cardinality.
pub(crate) fn commit_file_stats(
    executor: &dyn PlanExecutor,
    actions: Option<&RelationRef>,
    bin_boundaries: Option<&[i64]>,
) -> KernelResult<FileStatsDelta> {
    let Some(actions) = actions else {
        return file_stats_delta(&[], &[], bin_boundaries);
    };
    let boundaries = bin_boundaries.map_or_else(default_size_boundaries, <[i64]>::to_vec);
    let plan = aggregate_actions(
        PlanBuilder::relation_source(actions.clone()),
        &boundaries,
        None,
        false,
    )?;
    let rows: Vec<DeclarativeCrcPlanResult> = executor.execute_plan_into(plan)?;
    let (mut added, mut removed) = (vec![], vec![]);
    for row in rows {
        if row.invalid_file_stats().is_some() {
            return Err(invalid_file());
        }
        match row.kind {
            Some(kind::ADD) => added.push(row),
            Some(kind::REMOVE) => removed.push(row),
            _ => continue,
        }
    }
    file_stats_delta(&added, &removed, Some(&boundaries))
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

fn tail_schema(add: StructField) -> SchemaRef {
    schema_ref! {
        (add),
        (file_action_field(REMOVE_NAME)),
        (&SET_TRANSACTION_FIELD),
        (&DOMAIN_METADATA_FIELD),
        nullable COMMIT_INFO_NAME: { nullable OPERATION: STRING },
        nullable VERSION: LONG,
    }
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

fn action_kind(operation: &Expr, collect_metadata: bool) -> Expr {
    let known = [
        IGNORE_ADDS_OPERATIONS,
        IGNORE_REMOVES_OPERATIONS,
        APPLY_ALL_OPERATIONS,
    ]
    .concat();
    let mut cases = vec![
        (col!(ADD_NAME, PATH).is_not_null(), lit(kind::ADD)),
        (col!(REMOVE_NAME, PATH).is_not_null(), lit(kind::REMOVE)),
        (is_one_of(operation, &known), lit(kind::COMMIT)),
        (operation.clone().is_not_null(), lit(kind::UNKNOWN_COMMIT)),
    ];
    if collect_metadata {
        cases.push((
            col!(SET_TRANSACTION_NAME, APP_ID).is_not_null(),
            lit(kind::TXN),
        ));
        cases.push((
            col!(DOMAIN_METADATA_NAME, DOMAIN).is_not_null(),
            lit(kind::DOMAIN),
        ));
    }
    Expr::case_when(cases, null_lit(DataType::LONG))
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

/// Each commit's file statistics policy and operation, from its `commitInfo` row. A commit
/// without one has no entry.
// TODO: Record these operations in the commit operation cache (see `plan`), and sum the bins of
// cached commits, which have no version and were filtered in the plan, without a policy.
fn commit_policies(
    rows: &[DeclarativeCrcPlanResult],
) -> KernelResult<HashMap<Version, (FileStatsPolicy, Option<String>)>> {
    let mut policies = HashMap::new();
    for row in rows {
        let Some(kind @ (kind::COMMIT | kind::UNKNOWN_COMMIT)) = row.kind else {
            continue;
        };
        let policy = match (kind, row.operation.as_deref()) {
            (kind::COMMIT, Some(operation)) => FileStatsPolicy::for_operation(operation),
            _ => FileStatsPolicy::Unsupported,
        };
        policies.insert(row.commit_version()?, (policy, row.operation.clone()));
    }
    Ok(policies)
}

fn invalid_file() -> KernelError {
    KernelError::ChecksumWriteUnsupported(
        "Cannot resolve a CRC to write: a file action has an invalid size or DV".to_owned(),
    )
}

/// Whether `value` equals one of `options`. An empty list matches nothing.
fn is_one_of(value: &Expr, options: &[&str]) -> Predicate {
    Predicate::or_from(options.iter().map(|option| value.clone().eq(lit(*option))))
}

/// The file-size bin boundaries of `base`'s histogram, or the default ones.
fn size_boundaries(base: &Crc) -> Vec<i64> {
    base.file_stats()
        .and_then(|stats| stats.file_size_histogram())
        .map(|histogram| histogram.sorted_bin_boundaries().to_vec())
        .unwrap_or_else(default_size_boundaries)
}

/// Whether the delta advances DV statistics: when the table tracks them at `target` and `base`
/// has any of them for [`Crc::apply`] to advance.
fn tracks_base_dv_stats(base: &Crc, target: &CrcTarget) -> bool {
    tracks_dv_stats(&target.protocol, &target.metadata)
        && (base.num_deletion_vectors_opt.is_some()
            || base.num_deleted_records_opt.is_some()
            || base.deleted_record_counts_histogram_opt.is_some())
}
