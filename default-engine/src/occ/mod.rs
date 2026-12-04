//! Conflict detection for a transaction T that lost a commit race.
//!
//! This module needs the `occ` feature. The feature enables `delta_kernel/declarative-plans`, so
//! the build runs `protoc` and `prost-build`. The plan executor must run the `ScanJson`, `Project`
//! and `Aggregate` nodes that the winner check plan uses.

// Only the tests use the winner check plan until `detect_conflicts` exists.
#[cfg(test)]
mod winner_check_plan;

// Only the tests use these plans until `detect_conflicts` exists.
#[cfg(test)]
mod occ_plan;

#[cfg(test)]
mod tests;

// Only the tests use the items below until `detect_conflicts` exists.
#[cfg(test)]
use std::sync::LazyLock;

#[cfg(test)]
use delta_kernel::actions::{
    ADD_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, METADATA_NAME,
    PROTOCOL_NAME, REMOVE_NAME, SET_TRANSACTION_NAME,
};
#[cfg(test)]
use delta_kernel::committer::WinningCommit;
#[cfg(test)]
use delta_kernel::engine_data::RowVisitor;
#[cfg(test)]
use delta_kernel::expressions::Scalar;
#[cfg(test)]
use delta_kernel::plans::ir::nodes::ScanFile;
#[cfg(test)]
use delta_kernel::plans::{PlanBuilder, PlanResult};
#[cfg(test)]
use delta_kernel::schema::{SchemaRef, lazy_schema_ref};
#[cfg(test)]
use delta_kernel::table_properties::IsolationLevel;
#[cfg(test)]
use delta_kernel::transaction::ReadScope;
#[cfg(test)]
use delta_kernel::{KernelError, KernelResult, ROW_TRACKING_DOMAIN_NAME, Version};
#[cfg(test)]
pub use occ_plan::OccCheck;
#[cfg(test)]
pub use winner_check_plan::WinnerRule;
#[cfg(test)]
use winner_check_plan::WinnerSummary;

// Only the tests use these types until `detect_conflicts` exists.
/// A winner that conflicts with T.
#[cfg(test)]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    /// The version of the winning commit.
    pub version: Version,
    /// The winner's `commitInfo.operation`. `None` when the winner has no `commitInfo` action or
    /// no operation.
    pub operation: Option<String>,
    /// The check that the winner fails.
    pub kind: ConflictKind,
}

/// The check that a winning commit fails.
#[cfg(test)]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictKind {
    /// The winner breaks a winner rule.
    Winner(WinnerRule),
    /// The winner's file actions break an OCC check.
    Occ(OccCheck),
}

/// Returns the conflict at `version`, with the operation of that winner from `summaries`.
#[cfg(test)]
fn conflict_at(summaries: &[WinnerSummary], version: Version, kind: ConflictKind) -> Conflict {
    let operation = summaries
        .iter()
        .find(|summary| summary.version == version)
        .and_then(|summary| summary.operation.clone());
    Conflict {
        version,
        operation,
        kind,
    }
}

/// The facts about T that the plans read.
#[cfg(test)]
#[derive(Debug)]
struct LoserFacts<'a> {
    /// The table's `delta.isolationLevel`, or Serializable when the property is unset.
    isolation_level: IsolationLevel,
    /// At least one of T's file actions has `dataChange=true`.
    has_data_change: bool,
    /// T's operation changes data, like Delta Spark's `DeltaOperations.Operation.changesData`.
    operation_changes_data: bool,
    /// T writes a `metaData` action.
    changes_metadata: bool,
    /// T writes an action other than a file action, `metaData`, `domainMetadata` or `commitInfo`,
    /// such as `protocol` or `txn`.
    has_other_actions: bool,
    /// T removes a file or updates a deletion vector.
    rewrites_files: bool,
    /// The domains that T writes, including the domains of its removal tombstones.
    written_domains: Vec<String>,
    /// The app IDs whose `txn` version T read, plus every app ID that T writes in a `txn` action,
    /// because a writer reads the version first.
    read_app_ids: Vec<String>,
    /// The reads of T, borrowed from T.
    read_scope: &'a ReadScope,
}

#[cfg(test)]
impl LoserFacts<'_> {
    fn written_domains_except_row_tracking(&self) -> impl Iterator<Item = &str> {
        self.written_domains
            .iter()
            .map(String::as_str)
            .filter(|domain| *domain != ROW_TRACKING_DOMAIN_NAME)
    }
}

/// Winner rows are read from the commit file of each winner: a JSON scan with each row's winner
/// version in `VERSION`.
#[cfg(test)]
fn scan_winners<'a>(
    winners: impl IntoIterator<Item = &'a WinningCommit>,
    schema: SchemaRef,
) -> KernelResult<PlanBuilder> {
    let files = winners
        .into_iter()
        .map(|winner| {
            let version = i64::try_from(winner.version).map_err(|_| {
                KernelError::internal_error(format!(
                    "Winner version {} is too large",
                    winner.version
                ))
            })?;
            Ok(ScanFile {
                meta: winner.log_path.file_meta().clone(),
                file_constants: vec![version.into()],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::scan_json(files, &[VERSION], schema)
}

#[cfg(test)]
fn visit_batches<V: RowVisitor + Default>(result: PlanResult) -> KernelResult<V> {
    let mut visitor = V::default();
    for batch in result.into_data()? {
        visitor.visit_rows_of(batch?.as_ref())?;
    }
    Ok(visitor)
}

#[cfg(test)]
fn to_version(version: i64) -> KernelResult<Version> {
    Version::try_from(version)
        .map_err(|_| KernelError::internal_error(format!("Negative winner version {version}")))
}

// Only the tests use these checks until `detect_conflicts` exists.
/// Returns an error when a winner is a manifest commit.
///
/// Its file changes can live in a content tree that the plans don't read, and its `checkpoint`
/// array holds the table state, not changes.
#[cfg(test)]
fn ensure_no_manifest_commit(summaries: &[WinnerSummary]) -> KernelResult<()> {
    if let Some(summary) = summaries.iter().find(|summary| summary.is_manifest_commit) {
        return Err(KernelError::unsupported(format!(
            "Conflict detection does not support the manifest commit at version {}",
            summary.version
        )));
    }
    Ok(())
}

/// Returns an error when a winner removes the `delta.rowTracking` domain.
///
/// A rebased transaction takes its row IDs from the latest high-water mark. A reset mark could
/// assign IDs that already exist.
#[cfg(test)]
fn ensure_no_row_tracking_removal(summaries: &[WinnerSummary]) -> KernelResult<()> {
    if let Some(summary) = summaries
        .iter()
        .find(|summary| summary.removes_row_tracking)
    {
        return Err(KernelError::unsupported(format!(
            "The winning commit at version {} removes the `delta.rowTracking` domain",
            summary.version
        )));
    }
    Ok(())
}

#[cfg(test)]
const PARTITION_VALUES_FIELD: &str = "partitionValues";

/// The top-level action that a manifest commit writes.
#[cfg(test)]
const CHECKPOINT_ACTION_NAME: &str = "checkpoint";

/// The column that holds each winner's version in the plans.
#[cfg(test)]
const VERSION: &str = "version";
#[cfg(test)]
const PATH: &str = "path";

#[cfg(test)]
static PATH_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (PATH): STRING,
};

/// The rows of T's paths that the plans read. Each row is built once.
#[cfg(test)]
struct LoserRelations {
    /// The `path` of T's removes, deletion-vector updates and adds, one row for each.
    file_action_rows: Vec<Vec<Scalar>>,
    /// The `path` of the files that T read. Present only for `ReadScope::Files`.
    read_file_rows: Option<Vec<Vec<Scalar>>>,
}

#[cfg(test)]
impl LoserRelations {
    /// `removed` holds the paths of T's removes and DV updates. An add with the path of an
    /// existing file replaces that file, so `added` counts as removed too.
    fn from_paths(removed: &[String], added: Vec<String>, read_files: Option<&[String]>) -> Self {
        Self {
            file_action_rows: path_rows(removed.iter().chain(&added)),
            read_file_rows: read_files.map(path_rows),
        }
    }
}

/// One row of a `path` column for each path.
#[cfg(test)]
fn path_rows<'a>(paths: impl IntoIterator<Item = &'a String>) -> Vec<Vec<Scalar>> {
    paths
        .into_iter()
        .map(|path| vec![path.as_str().into()])
        .collect()
}
