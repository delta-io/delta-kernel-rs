//! Read a range of raw Delta commits.
//!
//! A [`CommitRange`] holds an inclusive `[start_version, end_version]` range and the list of
//! commit files; reads are lazy (no JSON I/O until [`CommitRange::commits`] is called).
//!
//! By default, [`CommitRangeBuilder::build`] validates that the range's commits are present and
//! contiguous. With the `internal-api` feature, a path-based builder may disable that build-time
//! validation to allow empty or reversed ranges; [`CommitRange::commits`] then returns
//! [`KernelError::CommitRange`].
//! For a single ascending pass over file metadata, `CommitRangeBuilder::into_commit_files`
//! reads from the listing directly without materializing a `CommitRange`.
//!
//! Two construction paths, differing only in how `_delta_log/` is listed at build time:
//! - [`CommitRange::builder_for`]: lists `_delta_log/` for the requested range.
//! - [`CommitRange::builder_from`]: reuses an existing snapshot's `LogSegment`, avoiding the
//!   listing.
//!
//! [`CommitRange::commits`] takes a list of [`DeltaAction`]
//! and an optional `start_snapshot`. When the snapshot is supplied, the iterator seeds its
//! `latest_protocol` / `latest_metadata` from it and the snapshot's version must match the
//! range's `start_version` (in ascending order) or `end_version` (in descending order). When
//! the snapshot is `None`, validation is purely commit-driven. See [`CommitRange::commits`]
//! for protocol-validation details. Reading commits or summaries rejects malformed retention
//! properties in any metadata encountered, even if a later commit repairs them.
//!
//! # Commit summaries
//!
//! With the experimental `declarative-cdf-in-dev` feature, `CommitRange::commit_summaries`
//! describes each commit of the range without exposing its actions: its version and timestamp,
//! the table's schema and partition columns, the schema changes it made, whether it changed data,
//! how many files it added and removed, and the operation and metrics its writer recorded. Prefer
//! it to [`CommitRange::commits`] when a connector needs these facts for many commits and its
//! engine provides a `PlanExecutor`: the executor can read the commit files in parallel, where
//! the iterator reads them one at a time.
//!
//! Kernel builds a declarative plan over the commit files, has the engine's plan executor run
//! it, validates every commit in ascending version order, and returns the summaries in the
//! range's [`CommitOrdering`]. Kernel checks what the Delta protocol defines, namely that it can
//! read each commit's protocol and metadata and which timestamp a commit has. Connector policy
//! stays with the connector: whether a schema change is compatible with a read, and which change
//! data feed processing a range of commits needs.
//!
//! # File changes
//!
//! With the same feature, `CommitRange::file_changes_plan` lists the files that the given commits
//! of a range added and removed, one `FileChange` row per commit and file path that the commit
//! changes data for. Unlike the summaries, Kernel returns this plan without executing it: its rows
//! belong to the connector.
//!
//! Before calling `CommitRange::file_changes_plan`, summarize the range with
//! `CommitRange::commit_summaries`, then pass the version of every commit whose summary does not
//! report `has_data_change` as `Some(false)`. The plan checks only its own rows, so it relies on
//! the summaries to reject unreadable commits and mixed `dataChange` values.
//!
//! # Example
//! ```no_run
//! use std::sync::Arc;
//! use delta_kernel::commit_range::{CommitRange, DeltaAction};
//! use delta_kernel::{Engine, Snapshot};
//! use delta_kernel::object_store::local::LocalFileSystem;
//! use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
//!
//! let engine: Arc<dyn Engine> =
//!     Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
//! let start_snapshot = Snapshot::builder_for("file:///data/T").at_version(0).build(engine.as_ref())?;
//! let range = CommitRange::builder_for("file:///data/T", 0)
//!     .with_end_version(4)
//!     .build(engine.as_ref())?;
//!
//! for commit in range.commits(
//!     engine.clone(),
//!     Some(start_snapshot),
//!     &[DeltaAction::Add, DeltaAction::Remove],
//! )? {
//!     let commit = commit?;
//!     println!("v={} ts={}", commit.version(), commit.timestamp());
//!     for batch in commit.get_actions(engine.as_ref())? {
//!         let _batch = batch?;
//!     }
//! }
//! # Ok::<(), delta_kernel::Error>(())
//! ```

mod actions;
mod builder;
#[cfg(feature = "declarative-cdf-in-dev")]
mod file_changes;
#[cfg(feature = "declarative-cdf-in-dev")]
mod schema_changes;
#[cfg(feature = "declarative-cdf-in-dev")]
mod summary;

use std::borrow::Cow;
use std::sync::Arc;

pub use actions::{CommitAction, DeltaAction};
pub use builder::{CommitOrdering, CommitRangeBuilder};
#[cfg(feature = "declarative-cdf-in-dev")]
pub use file_changes::{
    FileActionKind, FileChange, FileChangeSide, FileChangeViolation, RequiredField,
};
#[cfg(feature = "declarative-cdf-in-dev")]
pub use schema_changes::SchemaChange;
#[cfg(feature = "declarative-cdf-in-dev")]
pub use summary::{CommitSummary, TableState};
use url::Url;

use crate::actions::{
    ADD_FIELD, CDC_FIELD, CHECKPOINT_METADATA_FIELD, COMMIT_INFO_FIELD, COMMIT_INFO_NAME,
    DOMAIN_METADATA_FIELD, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol, REMOVE_FIELD,
    SET_TRANSACTION_FIELD, SIDECAR_FIELD,
};
#[cfg(feature = "declarative-cdf-in-dev")]
use crate::actions::{ADD_NAME, REMOVE_NAME};
#[cfg(feature = "declarative-cdf-in-dev")]
use crate::expressions::Expression;
use crate::path::ParsedLogPath;
use crate::schema::{ArrayType, MapType, SchemaRef, StructField, StructType};
use crate::snapshot::SnapshotRef;
use crate::table_configuration::TableConfiguration;
use crate::table_features::Operation;
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::require;
use crate::{Engine, Error, KernelError, KernelResult, Result, Version};

/// A range of Delta commits, holding resolved `[start_version, end_version]` bounds plus the
/// materialized commit-file pointers in `commit_files`.
///
/// The commit files are contiguous when the range was built with commit range validation
/// enabled. Otherwise, the range may be empty or contain gaps, and its bounds may be reversed.
///
/// The pointer order matches the [`CommitOrdering`] requested at build time (ascending by
/// default; reversed if [`CommitOrdering::DescendingOrder`]). Reading the underlying actions is
/// lazy via [`CommitRange::commits`].
#[derive(Debug)]
pub struct CommitRange {
    table_root: Url,
    commit_files: Vec<ParsedLogPath>,
    start_version: Version,
    end_version: Version,
    commit_ordering: CommitOrdering,
    supports_commit_actions: bool,
}

impl CommitRange {
    /// Begin building a [`CommitRange`] rooted at `table_root`, starting at `start_version`.
    pub fn builder_for(table_root: impl AsRef<str>, start_version: Version) -> CommitRangeBuilder {
        CommitRangeBuilder::new_for(table_root, start_version)
    }

    /// Begin building a [`CommitRange`] derived from an existing snapshot, starting at
    /// `start_version`.
    ///
    /// The snapshot's table root anchors the range, and the snapshot's `LogSegment` is
    /// reused to enumerate commits, avoiding an extra delta-log listing.
    pub fn builder_from(snapshot: SnapshotRef, start_version: Version) -> CommitRangeBuilder {
        CommitRangeBuilder::new_from(snapshot, start_version)
    }

    /// First version (inclusive) in the range.
    pub fn start_version(&self) -> Version {
        self.start_version
    }

    /// Last version (inclusive) in the range.
    pub fn end_version(&self) -> Version {
        self.end_version
    }

    /// The table root URL this range was built from.
    pub fn table_root(&self) -> &Url {
        &self.table_root
    }

    /// Iterator over the commits in the range, yielding one [`CommitAction`] per commit.
    ///
    /// - `engine`: performs the per-commit JSON reads.
    /// - `start_snapshot`: optional snapshot whose version anchors the range and seeds
    ///   protocol/metadata validation; `None` validates from the commits alone.
    /// - `actions`: the action kinds to project into each commit's read schema.
    ///
    /// Actions are returned raw, exactly as recorded in the commit JSON; no column-mapping
    /// translation is applied.
    ///
    /// This is operation-agnostic: requesting [`DeltaAction::Cdc`] returns the raw `cdc` action
    /// records and does NOT impose change-data-feed support (`Operation::Cdf`). It does not
    /// materialize a change data feed.
    ///
    /// In ascending order, each commit is validated against the protocol and metadata carried
    /// forward from earlier versions, so the range must be contiguous as validated by
    /// [`CommitRangeBuilder::build`]. Ranges built with commit range validation disabled may
    /// contain gaps; enumerate raw files with `CommitRangeBuilder::into_commit_files` instead.
    ///
    /// Returns [`KernelError::CommitRange`] if the range was built with commit range validation
    /// disabled, if `actions` is empty, or if `start_snapshot` belongs to a different table or its
    /// version does not match the range anchor. Returns `Err` if `actions` repeats a kind (two
    /// `CommitInfo` entries conflict whatever their schemas) or the table does not support
    /// scanning.
    pub fn commits(
        &self,
        engine: Arc<dyn Engine>,
        start_snapshot: Option<SnapshotRef>,
        actions: &[DeltaAction],
    ) -> Result<impl Iterator<Item = Result<CommitAction>> + Send + use<>> {
        self.require_commit_actions_supported("Commit action iteration")?;
        if actions.is_empty() {
            return Err(Error::Kernel(KernelError::CommitRange(
                "at least one DeltaAction must be requested".to_string(),
            )));
        }

        let (latest_protocol, latest_metadata) = match &start_snapshot {
            Some(snapshot) => {
                let (anchor_version, anchor_name) = match self.commit_ordering {
                    CommitOrdering::AscendingOrder => (self.start_version, "start_version"),
                    CommitOrdering::DescendingOrder => (self.end_version, "end_version"),
                };
                let table_config = snapshot.table_configuration();
                self.ensure_table_at(
                    table_config,
                    snapshot.version(),
                    "snapshot",
                    anchor_version,
                    anchor_name,
                )?;
                (
                    Some(table_config.protocol().clone()),
                    Some(table_config.metadata().clone()),
                )
            }
            None => (None, None),
        };

        let read_schema = Arc::new(StructType::try_new(actions.iter().map(action_to_field))?);

        Ok(CommitActionsIterator {
            engine,
            table_root: self.table_root.clone(),
            log_path_iter: self.commit_files.clone().into_iter(),
            commit_ordering: self.commit_ordering,
            read_schema,
            latest_protocol,
            latest_metadata,
        })
    }

    /// Checks that the commits of this range can be read, which `operation` needs. `operation`
    /// starts the error message.
    fn require_commit_actions_supported(&self, operation: &str) -> KernelResult<()> {
        require!(
            self.supports_commit_actions,
            KernelError::CommitRange(format!("{operation} is not supported for this range"))
        );
        Ok(())
    }

    /// Checks that `table_config` is the configuration of this range's table at `version`, that
    /// `version` is `anchor_version`, and that kernel can scan the table. In errors, `state_name`
    /// names where the configuration comes from and `anchor_name` names the anchor.
    fn ensure_table_at(
        &self,
        table_config: &TableConfiguration,
        version: Version,
        state_name: &str,
        anchor_version: Version,
        anchor_name: &str,
    ) -> Result<()> {
        if table_config.table_root() != &self.table_root {
            return Err(Error::Kernel(KernelError::CommitRange(format!(
                "{state_name} table root ({}) does not match commit range table root ({})",
                table_config.table_root(),
                self.table_root,
            ))));
        }
        if version != anchor_version {
            return Err(Error::Kernel(KernelError::CommitRange(format!(
                "{state_name} version {version} does not match {anchor_name} ({anchor_version})",
            ))));
        }
        table_config.ensure_operation_supported(Operation::Scan)
    }
}

/// Iterator yielded by [`CommitRange::commits`]. Holds the iterator's accumulated
/// `latest_protocol` / `latest_metadata` and
/// constructs a fresh [`CommitAction`] for each commit, running per-commit protocol
/// validation before yielding.
pub(crate) struct CommitActionsIterator {
    engine: Arc<dyn Engine>,
    table_root: Url,
    log_path_iter: std::vec::IntoIter<ParsedLogPath>,
    commit_ordering: CommitOrdering,
    read_schema: SchemaRef,
    latest_protocol: Option<Protocol>,
    latest_metadata: Option<Metadata>,
}

impl CommitActionsIterator {
    /// Build and validate a `CommitAction` for `log_path` (seeded with the iterator's accumulated
    /// state), then advance that state for the next commit.
    ///
    /// Accumulated `(Protocol, Metadata)` only flows forward in ascending order. Walking backward
    /// can't reconstruct an earlier version's effective state, so descending resets it to `None`.
    /// Commits below the anchor are validated/timestamped best-effort against only their own
    /// actions. Another solution is to walk the commit in ascending then reversing in the
    /// [`CommitOrdering::DescendingOrder`] scenario.
    fn try_advance(&mut self, log_path: ParsedLogPath) -> Result<CommitAction> {
        let version = log_path.version;
        let commit_action = CommitAction::try_new(
            self.engine.as_ref(),
            self.table_root.clone(),
            log_path,
            self.read_schema.clone(),
            self.latest_protocol.clone(),
            self.latest_metadata.clone(),
        )
        .map_err(|error| add_version_context(version, error))?;

        match self.commit_ordering {
            CommitOrdering::AscendingOrder => {
                self.latest_protocol = commit_action.protocol().cloned();
                self.latest_metadata = commit_action.metadata().cloned();
            }
            CommitOrdering::DescendingOrder => {
                self.latest_protocol = None;
                self.latest_metadata = None;
            }
        }
        Ok(commit_action)
    }
}

/// Adds commit-version context where the diagnostic can carry it.
fn add_version_context(version: Version, error: Error) -> Error {
    match error {
        Error::Kernel(error) => Error::Kernel(with_version_context(version, error)),
        Error::Delta(error) => Error::Delta(error.with_context(format!("commit v={version}"))),
    }
}

/// Adds commit-version context to textual diagnostics, preserving structured interval errors,
/// cancellation, and captured backtraces.
fn with_version_context(version: Version, err: KernelError) -> KernelError {
    match err {
        KernelError::Backtraced { source, backtrace } => KernelError::Backtraced {
            source: Box::new(with_version_context(version, *source)),
            backtrace,
        },
        KernelError::Cancelled => KernelError::Cancelled,
        error @ KernelError::ParseIntervalError(_) => error,
        KernelError::Unsupported(msg) => {
            KernelError::Unsupported(format!("commit v={version}: {msg}"))
        }
        KernelError::InvalidProtocol(msg) => {
            KernelError::InvalidProtocol(format!("commit v={version}: {msg}"))
        }
        KernelError::Schema(msg) => KernelError::Schema(format!("commit v={version}: {msg}")),
        other => KernelError::generic(format!("commit v={version}: {other}")),
    }
}

impl Iterator for CommitActionsIterator {
    type Item = Result<CommitAction>;

    fn next(&mut self) -> Option<Self::Item> {
        let log_path = self.log_path_iter.next()?;
        Some(self.try_advance(log_path))
    }
}

/// Whether the `add` or `remove` action of an action row changes data. A connector derives which
/// commits to list file changes for from the summaries, so both plans must use this predicate.
#[cfg(feature = "declarative-cdf-in-dev")]
fn file_data_change() -> Expression {
    // An action row holds either an add or a remove, so the present one decides.
    Expression::coalesce([
        Expression::column([ADD_NAME, crate::scan::log_replay::DATA_CHANGE_NAME]),
        Expression::column([REMOVE_NAME, crate::scan::log_replay::DATA_CHANGE_NAME]),
    ])
}

/// Build the nullable [`StructField`] that represents this action kind in the read schema.
fn action_to_field(action: &DeltaAction) -> StructField {
    let caller_commit_info;
    NullableActionTransform
        .transform_struct_field(match action {
            DeltaAction::Add => &ADD_FIELD,
            DeltaAction::Remove => &REMOVE_FIELD,
            DeltaAction::Metadata => &METADATA_FIELD,
            DeltaAction::Protocol => &PROTOCOL_FIELD,
            DeltaAction::CommitInfo { read_schema: None } => &COMMIT_INFO_FIELD,
            DeltaAction::CommitInfo {
                read_schema: Some(schema),
            } => {
                caller_commit_info = StructField::nullable(COMMIT_INFO_NAME, schema.clone());
                &caller_commit_info
            }
            DeltaAction::Cdc => &CDC_FIELD,
            DeltaAction::DomainMetadata => &DOMAIN_METADATA_FIELD,
            DeltaAction::SetTxn => &SET_TRANSACTION_FIELD,
            DeltaAction::CheckpointMetadata => &CHECKPOINT_METADATA_FIELD,
            DeltaAction::Sidecar => &SIDECAR_FIELD,
        })
        .into_owned()
}

struct NullableActionTransform;

impl<'a> SchemaTransform<'a> for NullableActionTransform {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Cow<'a, StructField> {
        let data_type = self.transform(&field.data_type);
        match data_type {
            Cow::Borrowed(_) if field.is_nullable() => Cow::Borrowed(field),
            data_type => Cow::Owned(StructField {
                name: field.name.clone(),
                data_type: data_type.into_owned(),
                nullable: true,
                metadata: field.metadata.clone(),
            }),
        }
    }

    fn transform_array(&mut self, array: &'a ArrayType) -> Cow<'a, ArrayType> {
        let element_type = self.transform_array_element(array.element_type());
        match element_type {
            Cow::Borrowed(_) if array.contains_null() => Cow::Borrowed(array),
            element_type => Cow::Owned(ArrayType::new(element_type.into_owned(), true)),
        }
    }

    fn transform_map(&mut self, map: &'a MapType) -> Cow<'a, MapType> {
        let key_type = self.transform_map_key(map.key_type());
        let value_type = self.transform_map_value(map.value_type());
        match (key_type, value_type) {
            (Cow::Borrowed(_), Cow::Borrowed(_)) if map.value_contains_null() => Cow::Borrowed(map),
            (key_type, value_type) => Cow::Owned(MapType::new(
                key_type.into_owned(),
                value_type.into_owned(),
                true,
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::backtrace::Backtrace;
    use std::collections::HashMap;
    use std::mem::discriminant;
    use std::path::PathBuf;
    use std::sync::Arc;

    use test_utils::{add_commit, assert_result_error_with_message};

    use super::*;
    use crate::actions::visitors::{AddVisitor, RemoveVisitor};
    use crate::actions::{Add, Remove};
    use crate::arrow::array::{Array, AsArray, MapArray, StringArray, StructArray};
    use crate::arrow::datatypes::Int64Type;
    use crate::engine::CancellableEngine;
    use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
    use crate::engine::sync::SyncEngine;
    use crate::engine_data::RowVisitor;
    use crate::object_store::memory::InMemory;
    #[cfg(feature = "declarative-cdf-in-dev")]
    use crate::schema::{ColumnMetadataKey, DataType, MetadataValue};
    use crate::schema::{DUPLICATE_FIELD_NAME_ERROR_PREFIX, schema_ref};
    use crate::table_properties::ParseIntervalError;
    use crate::unit_test_utils::TestCancellationToken;
    use crate::utils::FoldWithOption as _;
    use crate::{DeltaError, DeltaErrorCondition, Error, LogPath, Snapshot};

    /// Open a `CommitRange` over `table-with-dv-small` with a matching anchor snapshot.
    /// `start_version` drives both the range's start version and the snapshot's version.
    fn open_test_range_at(start_version: Version) -> (CommitRange, Arc<dyn Engine>, SnapshotRef) {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let table_root = url::Url::from_directory_path(path).unwrap();
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let range = CommitRange::builder_for(table_root.as_str(), start_version)
            .with_end_version(1)
            .build(engine.as_ref())
            .unwrap();
        let anchor_snapshot = Snapshot::builder_for(table_root.as_str())
            .at_version(start_version)
            .build(engine.as_ref())
            .unwrap();
        (range, engine, anchor_snapshot)
    }

    #[test]
    fn delta_commit_error_preserves_catalog_metadata_and_version_context() {
        let error = DeltaError::invalid_version(
            -1,
            Some(Box::new(KernelError::generic("negative version"))),
        )
        .with_context("commit v=7".to_owned());
        assert_eq!(error.condition(), DeltaErrorCondition::DeltaVersionInvalid);
        assert_eq!(error.parameters()[0].value(), "-1");
        let context = std::error::Error::source(&error).unwrap();
        assert_eq!(context.to_string(), "commit v=7");
        assert!(matches!(
            context.source().unwrap().downcast_ref::<KernelError>(),
            Some(KernelError::Generic(message)) if message == "negative version"
        ));
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn commit_iterator_preserves_delta_error_and_version_context(
        #[values(CommitOrdering::AscendingOrder, CommitOrdering::DescendingOrder)]
        ordering: CommitOrdering,
    ) {
        let valid_commit = format!("{VALID_PROTOCOL_LINE}\n{VALID_METADATA_LINE}");
        let mut metadata: serde_json::Value = serde_json::from_str(VALID_METADATA_LINE).unwrap();
        metadata["metaData"]["schemaString"] = serde_json::json!(
            r#"{"type":"struct","fields":[{"name":"p","type":"integer","nullable":true,"metadata":{}}]}"#
        );
        metadata["metaData"]["partitionColumns"] = serde_json::json!(["p", "p"]);
        let invalid_commit = format!("{VALID_PROTOCOL_LINE}\n{metadata}");
        let (engine, table_root) =
            engine_with_commits(&[(0, &valid_commit), (1, &invalid_commit), (2, &valid_commit)])
                .await;
        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(2)
            .with_ordering(ordering)
            .build(engine.as_ref())
            .unwrap();
        let mut commits = range
            .commits(engine, None, &[DeltaAction::Metadata])
            .unwrap();
        let first_version = if ordering == CommitOrdering::AscendingOrder {
            0
        } else {
            2
        };
        assert_eq!(commits.next().unwrap().unwrap().version(), first_version);
        let Err(Error::Delta(error)) = commits.next().unwrap() else {
            panic!("duplicate partition columns must produce a Delta error");
        };
        assert_eq!(
            error.condition(),
            DeltaErrorCondition::DeltaDuplicateColumnsFoundPartitionColumns
        );
        assert_eq!(error.parameters()[0].value(), "p");
        let context = std::error::Error::source(&error).unwrap();
        assert_eq!(context.to_string(), "commit v=1");
        let source = context
            .source()
            .unwrap()
            .downcast_ref::<KernelError>()
            .unwrap();
        assert!(matches!(
            source.without_backtrace(),
            KernelError::Generic(message) if message == "Duplicate partition column: 'p'"
        ));
    }

    #[test]
    fn test_commits_yields_one_per_commit_in_range() {
        let (range, engine, anchor_snapshot) = open_test_range_at(0);
        let files = &range.commit_files;
        assert_eq!(
            files.len(),
            2,
            "table-with-dv-small has 2 commits (v=0..=1)"
        );

        let actions = [DeltaAction::Add, DeltaAction::Remove];
        let collected = range
            .commits(engine, Some(anchor_snapshot), &actions)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        assert_eq!(collected.len(), 2, "yield one CommitAction per commit");
        for (i, ca) in collected.iter().enumerate() {
            assert_eq!(ca.version(), i as u64, "commit {i} version");
            assert_eq!(
                ca.timestamp(),
                files[i].location.last_modified,
                "commit {i} timestamp must match file last_modified",
            );
        }
    }

    #[rstest::rstest]
    fn commit_header_read_preserves_cancellation(#[values(false, true)] cancelled: bool) {
        let (range, engine, snapshot) = open_test_range_at(0);
        let token = Arc::new(TestCancellationToken::default());
        let engine = Arc::new(CancellableEngine::new(engine.as_ref(), token.clone()));
        let mut commits = range
            .commits(engine, Some(snapshot), &[DeltaAction::Add])
            .unwrap();
        if cancelled {
            token.cancel();
        }
        let result = commits.next().unwrap();
        if cancelled {
            assert!(matches!(result, Err(Error::Kernel(KernelError::Cancelled))));
        } else {
            assert_eq!(result.unwrap().version(), 0);
        }
    }

    #[test]
    fn test_commits_actions_project_to_requested_schema() {
        // v=1 of table-with-dv-small contains commitInfo + remove + add (DV rewrite).
        // The remove and add reference the same physical file path.
        let (range, engine, anchor_snapshot) = open_test_range_at(1);

        let actions = [DeltaAction::Add, DeltaAction::Remove];
        let mut iter = range
            .commits(engine.clone(), Some(anchor_snapshot), &actions)
            .unwrap();
        let commit = iter.next().expect("v=1 commit").unwrap();
        assert_eq!(commit.version(), 1);
        assert!(iter.next().is_none(), "single-commit range yields only v=1");

        let mut add_visitor = AddVisitor::default();
        let mut remove_visitor = RemoveVisitor::default();
        for batch_res in commit.get_actions(engine.as_ref()).unwrap() {
            let batch = batch_res.unwrap();
            add_visitor.visit_rows_of(batch.as_ref()).unwrap();
            remove_visitor.visit_rows_of(batch.as_ref()).unwrap();
        }
        assert_eq!(add_visitor.adds.len(), 1, "v=1 has exactly one add");
        assert_eq!(
            remove_visitor.removes.len(),
            1,
            "v=1 has exactly one remove"
        );
    }

    #[tokio::test]
    async fn test_commits_project_commit_info_operation_metrics() {
        let commit = r#"{"commitInfo":{"timestamp":1000,"operation":"WRITE","operationMetrics":{"numFiles":"1","numOutputRows":"2"}}}"#;
        let (engine, table_root) = engine_with_commits(&[(0, commit)]).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(0)
            .build(engine.as_ref())
            .unwrap();

        let mut commit_iter = range
            .commits(
                engine.clone(),
                None,
                &[DeltaAction::CommitInfo { read_schema: None }],
            )
            .unwrap();
        let commit = commit_iter.next().expect("v=0 commit").unwrap();
        let mut batches = commit.get_actions(engine.as_ref()).unwrap();
        let record_batch = batches
            .next()
            .expect("commit action batch")
            .unwrap()
            .try_into_record_batch()
            .unwrap();

        let commit_info = record_batch
            .column_by_name("commitInfo")
            .expect("commitInfo column")
            .as_struct_opt()
            .expect("commitInfo should be a struct");
        let operation_metrics = commit_info
            .column_by_name("operationMetrics")
            .expect("commitInfo.operationMetrics column")
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("operationMetrics should be a map");

        let entries = operation_metrics.value(0);
        let keys = entries
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("operationMetrics keys should be strings");
        let values = entries
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("operationMetrics values should be strings");
        let metrics: HashMap<_, _> = (0..entries.len())
            .map(|idx| (keys.value(idx), values.value(idx)))
            .collect();

        assert_eq!(metrics.get("numFiles"), Some(&"1"));
        assert_eq!(metrics.get("numOutputRows"), Some(&"2"));
        assert!(batches.next().is_none(), "single-line commit has one batch");
        assert!(commit_iter.next().is_none(), "single-commit range");
    }

    #[tokio::test]
    async fn test_commits_read_commit_info_with_caller_schema() {
        // GIVEN: v=0 records keys that kernel does not read. v=1 lacks `userId` and
        // `pipeline.runId`, which the caller declares not null.
        let v0 = r#"{"commitInfo":{"inCommitTimestamp":700000,"timestamp":0,"operation":"WRITE","userId":"42","pipeline":{"runId":17}}}"#;
        let v0 = format!("{v0}\n{ICT_PROTOCOL_LINE}\n{ICT_METADATA_ENABLED}");
        let v1 = r#"{"commitInfo":{"inCommitTimestamp":700001,"timestamp":0,"operation":"WRITE","pipeline":{}}}"#;
        let (engine, table_root) = engine_with_commits(&[(0, v0.as_str()), (1, v1)]).await;
        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(1)
            .build(engine.as_ref())
            .unwrap();
        let schema = schema_ref! {
            nullable "operation": STRING,
            not_null "userId": STRING,
            nullable "pipeline": { not_null "runId": LONG },
        };

        // WHEN: the caller reads commitInfo with its own schema.
        let actions = [DeltaAction::CommitInfo {
            read_schema: Some(schema),
        }];
        let commits = range
            .commits(engine.clone(), None, &actions)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        // THEN: the timestamps do not depend on the schema, v=0 returns the caller's keys, and
        // v=1 returns nulls for the keys it lacks.
        assert_eq!(commits[0].timestamp(), 700_000);
        assert_eq!(commits[1].timestamp(), 700_001);
        let first = single_commit_info_batch(&commits[0], engine.as_ref());
        assert_eq!(first.column_names(), ["operation", "userId", "pipeline"]);
        assert_eq!(first.column(0).as_string::<i32>().value(0), "WRITE");
        assert_eq!(first.column(1).as_string::<i32>().value(0), "42");
        let run_id = first.column(2).as_struct().column(0);
        assert_eq!(run_id.as_primitive::<Int64Type>().value(0), 17);
        let second = single_commit_info_batch(&commits[1], engine.as_ref());
        assert_eq!(second.column(0).as_string::<i32>().value(0), "WRITE");
        assert!(second.column(1).is_null(0));
        assert!(second.column(2).is_valid(0));
        assert!(second.column(2).as_struct().column(0).is_null(0));
    }

    #[tokio::test]
    async fn test_commits_caller_schema_ignores_commit_info_keys_outside_it() {
        // GIVEN: a commit whose `operationParameters` holds an object, which kernel's `commitInfo`
        // schema cannot decode.
        let commit = r#"{"commitInfo":{"inCommitTimestamp":700000,"timestamp":0,"operation":"WRITE","operationParameters":{"predicate":{"column":"id"}}}}"#;
        let commit = format!("{commit}\n{ICT_PROTOCOL_LINE}\n{ICT_METADATA_ENABLED}");
        let (engine, table_root) = engine_with_commits(&[(0, commit.as_str())]).await;
        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(0)
            .build(engine.as_ref())
            .unwrap();
        let schema = schema_ref! { nullable "operation": STRING };

        // WHEN: the caller reads only `operation`.
        let actions = [DeltaAction::CommitInfo {
            read_schema: Some(schema),
        }];
        let commits = range
            .commits(engine.clone(), None, &actions)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        // THEN: the commit resolves its timestamp and returns `operation`.
        assert_eq!(commits[0].timestamp(), 700_000);
        let commit_info = single_commit_info_batch(&commits[0], engine.as_ref());
        assert_eq!(commit_info.column(0).as_string::<i32>().value(0), "WRITE");
    }

    #[tokio::test]
    async fn test_commits_caller_schema_unconvertible_value_fails_commit_batches() {
        // GIVEN: a commit whose `operation` is a string that is not a number.
        let commit = commit_info_with_ict(700_000);
        let commit = format!("{commit}\n{ICT_PROTOCOL_LINE}\n{ICT_METADATA_ENABLED}");
        let (engine, table_root) = engine_with_commits(&[(0, commit.as_str())]).await;
        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(0)
            .build(engine.as_ref())
            .unwrap();
        let schema = schema_ref! { nullable "operation": LONG };

        // WHEN: the caller reads `operation` as a number, and the protocol with it.
        let actions = [
            DeltaAction::CommitInfo {
                read_schema: Some(schema),
            },
            DeltaAction::Protocol,
        ];
        let commits = range
            .commits(engine.clone(), None, &actions)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        // THEN: the commit keeps its timestamp, and its batch fails with the protocol in it.
        assert_eq!(commits[0].timestamp(), 700_000);
        let mut batches = commits[0].get_actions(engine.as_ref()).unwrap();
        let batch = batches.next().expect("commit action batch");
        assert_result_error_with_message(batch.map(|_| ()), "whilst decoding field 'operation'");
    }

    #[test]
    fn test_commits_errors_on_commit_info_requested_twice() {
        let (range, engine, anchor_snapshot) = open_test_range_at(0);
        let schema = schema_ref! { nullable "operation": STRING };
        let actions = [
            DeltaAction::CommitInfo { read_schema: None },
            DeltaAction::CommitInfo {
                read_schema: Some(schema),
            },
        ];
        let result = range.commits(engine, Some(anchor_snapshot), &actions);
        assert_result_error_with_message(
            result.map(|_| ()),
            &format!("{DUPLICATE_FIELD_NAME_ERROR_PREFIX}: 'commitInfo'"),
        );
    }

    #[tokio::test]
    async fn test_commits_project_commit_info_map_value_shapes() {
        let commits = [
            (
                0,
                r#"{"commitInfo":{"timestamp":1000,"operation":"CREATE TABLE","operationParameters":{"description":null,"partitionBy":"[]","statsOnLoad":false},"operationMetrics":{}}}"#,
            ),
            (
                1,
                r#"{"commitInfo":{"timestamp":1001,"operation":"WRITE","operationParameters":{"mode":"Append"},"operationMetrics":{"numFiles":"1","numOutputRows":"2"}}}"#,
            ),
            (
                2,
                r#"{"commitInfo":{"timestamp":1002,"operation":"WRITE","operationParameters":{"mode":"Append"}}}"#,
            ),
            (
                3,
                r#"{"commitInfo":{"timestamp":1003,"operation":"WRITE","operationParameters":{"mode":"Append"},"operationMetrics":null}}"#,
            ),
        ];
        let (engine, table_root) = engine_with_commits(&commits).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(3)
            .build(engine.as_ref())
            .unwrap();

        let mut commit_iter = range
            .commits(
                engine.clone(),
                None,
                &[DeltaAction::CommitInfo { read_schema: None }],
            )
            .unwrap();

        let commit = commit_iter.next().expect("v=0 commit").unwrap();
        let commit_info = single_commit_info_batch(&commit, engine.as_ref());
        let operation_parameters = commit_info_map(&commit_info, "operationParameters");
        assert_eq!(operation_parameters.get("description"), Some(&None));
        assert_eq!(
            operation_parameters.get("partitionBy"),
            Some(&Some("[]".to_string()))
        );
        assert_eq!(
            operation_parameters.get("statsOnLoad"),
            Some(&Some("false".to_string()))
        );

        let operation_metrics = commit_info
            .column_by_name("operationMetrics")
            .expect("commitInfo.operationMetrics column")
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("operationMetrics should be a map");
        assert_eq!(operation_metrics.value(0).len(), 0);

        let commit = commit_iter.next().expect("v=1 commit").unwrap();
        let commit_info = single_commit_info_batch(&commit, engine.as_ref());
        let operation_metrics = commit_info_map(&commit_info, "operationMetrics");
        assert_eq!(
            operation_metrics.get("numFiles"),
            Some(&Some("1".to_string()))
        );
        assert_eq!(
            operation_metrics.get("numOutputRows"),
            Some(&Some("2".to_string()))
        );

        let commit = commit_iter.next().expect("v=2 commit").unwrap();
        let commit_info = single_commit_info_batch(&commit, engine.as_ref());
        let operation_metrics = commit_info
            .column_by_name("operationMetrics")
            .expect("commitInfo.operationMetrics column")
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("operationMetrics should be a map");
        assert!(
            operation_metrics.is_null(0),
            "absent operationMetrics should project as a null map"
        );

        let commit = commit_iter.next().expect("v=3 commit").unwrap();
        let commit_info = single_commit_info_batch(&commit, engine.as_ref());
        let operation_metrics = commit_info
            .column_by_name("operationMetrics")
            .expect("commitInfo.operationMetrics column")
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("operationMetrics should be a map");
        assert!(
            operation_metrics.is_null(0),
            "explicit null operationMetrics should project as a null map"
        );
        assert!(commit_iter.next().is_none(), "four-commit range");
    }

    #[rstest::rstest]
    #[case::kernel_schema(None)]
    #[case::caller_schema(Some(schema_ref! {
        not_null "operation": STRING,
        not_null "tags": [ not_null STRING ],
        not_null "params": { STRING => not_null STRING },
        not_null "pipeline": { not_null "runId": LONG },
    }))]
    #[tokio::test]
    async fn test_commits_project_nullable_children_for_absent_actions(
        #[case] read_schema: Option<SchemaRef>,
    ) {
        let commit = r#"{"commitInfo":{"timestamp":1000,"operation":"WRITE"}}
{"add":{"path":"part-00000.parquet","partitionValues":{},"size":1,"modificationTime":1000,"dataChange":true}}"#;
        let (engine, table_root) = engine_with_commits(&[(0, commit)]).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(0)
            .build(engine.as_ref())
            .unwrap();

        let mut commit_iter = range
            .commits(
                engine.clone(),
                None,
                &[DeltaAction::CommitInfo { read_schema }, DeltaAction::Add],
            )
            .unwrap();
        let commit = commit_iter.next().expect("v=0 commit").unwrap();
        let mut batches = commit.get_actions(engine.as_ref()).unwrap();
        let record_batch = batches
            .next()
            .expect("commit action batch")
            .unwrap()
            .try_into_record_batch()
            .unwrap();

        let commit_info = record_batch
            .column_by_name("commitInfo")
            .expect("commitInfo column")
            .as_struct_opt()
            .expect("commitInfo should be a struct");
        assert!(commit_info.is_valid(0), "first row is commitInfo");
        assert!(
            commit_info.is_null(1),
            "second row is add, so commitInfo is null"
        );

        StructArray::try_new(
            commit_info.fields().clone(),
            commit_info.columns().to_vec(),
            commit_info.nulls().cloned(),
        )
        .expect("nullable action children should revalidate");

        let add = record_batch
            .column_by_name("add")
            .expect("add column")
            .as_struct_opt()
            .expect("add should be a struct");
        assert_eq!(add.len(), 2);
        assert!(add.is_null(0), "first row is commitInfo, so add is null");
        assert!(add.is_valid(1), "second row is add");

        StructArray::try_new(
            add.fields().clone(),
            add.columns().to_vec(),
            add.nulls().cloned(),
        )
        .expect("nullable action children should revalidate");

        assert!(batches.next().is_none(), "two-line commit has one batch");
        assert!(commit_iter.next().is_none(), "single-commit range");
    }

    fn single_commit_info_batch(
        commit: &CommitAction,
        engine: &dyn Engine,
    ) -> crate::arrow::array::StructArray {
        let mut batches = commit.get_actions(engine).unwrap();
        let record_batch = batches
            .next()
            .expect("commit action batch")
            .unwrap()
            .try_into_record_batch()
            .unwrap();
        assert!(batches.next().is_none(), "single-line commit has one batch");
        record_batch
            .column_by_name("commitInfo")
            .expect("commitInfo column")
            .as_struct_opt()
            .expect("commitInfo should be a struct")
            .clone()
    }

    fn commit_info_map(
        commit_info: &crate::arrow::array::StructArray,
        field_name: &str,
    ) -> HashMap<String, Option<String>> {
        let map = commit_info
            .column_by_name(field_name)
            .unwrap_or_else(|| panic!("commitInfo.{field_name} column"))
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap_or_else(|| panic!("{field_name} should be a map"));
        let entries = map.value(0);
        let keys = entries
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap_or_else(|| panic!("{field_name} keys should be strings"));
        let values = entries
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap_or_else(|| panic!("{field_name} values should be strings"));

        (0..entries.len())
            .map(|idx| {
                let value = if values.is_null(idx) {
                    None
                } else {
                    Some(values.value(idx).to_string())
                };
                (keys.value(idx).to_string(), value)
            })
            .collect()
    }

    /// Build an in-memory engine pre-loaded with `commits` (each `(version, body)` pair becomes
    /// a commit JSON file) and return `(engine, table_root)`. Tests that need a forged commit
    /// log use this instead of touching the filesystem.
    pub(super) async fn engine_with_commits(
        commits: &[(u64, &str)],
    ) -> (Arc<dyn Engine>, &'static str) {
        let store = Arc::new(InMemory::new());
        let table_root = "memory:///";
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new_with_store(store.clone()));
        for (version, body) in commits {
            add_commit(table_root, store.as_ref(), *version, body.to_string())
                .await
                .unwrap();
        }
        (engine, table_root)
    }

    /// The range `[start_version, end_version]` of the table at `table_root`.
    #[cfg(feature = "declarative-cdf-in-dev")]
    pub(super) fn range_over(
        engine: &dyn Engine,
        table_root: &str,
        start_version: Version,
        end_version: Version,
    ) -> CommitRange {
        CommitRange::builder_for(table_root, start_version)
            .with_end_version(end_version)
            .build(engine)
            .unwrap()
    }

    /// Drain every batch of every commit yielded by `range.commits(...)`, returning the
    /// first error encountered. Used by the protocol-validation tests below.
    fn drain_commits(
        range: &CommitRange,
        engine: Arc<dyn Engine>,
        start_snapshot: Option<SnapshotRef>,
        actions: &[DeltaAction],
    ) -> Result<()> {
        for commit_res in range.commits(engine.clone(), start_snapshot, actions)? {
            let commit = commit_res?;
            for batch_res in commit.get_actions(engine.as_ref())? {
                batch_res?;
            }
        }
        Ok(())
    }

    pub(super) const VALID_PROTOCOL_LINE: &str =
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":1}}"#;
    pub(super) const UNSUPPORTED_PROTOCOL_LINE: &str = r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["futureFeature"],"writerFeatures":["futureFeature"]}}"#;
    pub(super) const VALID_METADATA_LINE: &str = r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{},"createdTime":1000}}"#;
    /// Like [`VALID_METADATA_LINE`] but with a non-empty `configuration` (`foo=bar`), used to
    /// forge a metadata-only change in a later commit.
    const METADATA_CONFIG_CHANGE_LINE: &str = r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{"foo":"bar"},"createdTime":2000}}"#;

    #[rstest::rstest]
    #[case::too_high_reader_version(
        r#"{"protocol":{"minReaderVersion":99,"minWriterVersion":99}}"#,
        |err: &KernelError| matches!(err, KernelError::Unsupported(_)),
    )]
    #[case::too_low_reader_version(
        r#"{"protocol":{"minReaderVersion":0,"minWriterVersion":1}}"#,
        |err: &KernelError| matches!(err, KernelError::InvalidProtocol(_)),
    )]
    #[tokio::test]
    async fn test_commits_errors_on_unsupported_reader_version(
        #[case] v1: &str,
        #[case] is_expected_err: fn(&KernelError) -> bool,
    ) {
        let v0 = format!("{}\n{}", VALID_PROTOCOL_LINE, VALID_METADATA_LINE);
        let (engine, table_root) = engine_with_commits(&[(0, &v0), (1, v1)]).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(1)
            .build(engine.as_ref())
            .expect("build should succeed; validation runs during iteration");

        let anchor_snapshot = Snapshot::builder_for(table_root)
            .at_version(0)
            .build(engine.as_ref())
            .unwrap();

        let actions = [DeltaAction::Add, DeltaAction::Remove];
        let err = drain_commits(&range, engine, Some(anchor_snapshot), &actions)
            .expect_err("v=1 reader version must be rejected");
        assert!(
            matches!(&err, Error::Kernel(error) if is_expected_err(error)),
            "unexpected error variant: {err:?}"
        );
    }

    #[rstest::rstest]
    #[case::ascending_rejects_unsupported_feature(
        CommitOrdering::AscendingOrder,
        format!("{}\n{}", VALID_PROTOCOL_LINE, VALID_METADATA_LINE),
        UNSUPPORTED_PROTOCOL_LINE.to_string(),
        0,
        Some("futureFeature"),
    )]
    #[case::descending_rejects_unsupported_feature_in_earlier_commit(
        CommitOrdering::DescendingOrder,
        format!(
            "{}\n{}",
            UNSUPPORTED_PROTOCOL_LINE,
            VALID_METADATA_LINE,
        ),
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":1}}"#.to_string(),
        1,
        Some("futureFeature"),
    )]
    #[case::ascending_metadata_change(
        CommitOrdering::AscendingOrder,
        format!("{}\n{}", VALID_PROTOCOL_LINE, VALID_METADATA_LINE),
        METADATA_CONFIG_CHANGE_LINE.to_string(),
        0,
        None,
    )]
    #[tokio::test]
    async fn test_commits_validation_governed_by_ordering(
        #[case] ordering: CommitOrdering,
        #[case] v0: String,
        #[case] v1: String,
        #[case] snapshot_version: Version,
        #[case] expected_err_substring: Option<&str>,
    ) {
        let (engine, table_root) = engine_with_commits(&[(0, &v0), (1, &v1)]).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(1)
            .with_ordering(ordering)
            .build(engine.as_ref())
            .expect("build should succeed");

        let snapshot = Snapshot::builder_for(table_root)
            .at_version(snapshot_version)
            .build(engine.as_ref())
            .expect("snapshot at the ordering's anchor must build");

        let actions = [DeltaAction::Add, DeltaAction::Remove];
        let result = drain_commits(&range, engine, Some(snapshot), &actions);
        match expected_err_substring {
            Some(needle) => {
                let err = result.expect_err("expected per-commit validation to reject");
                let msg = format!("{err}");
                assert!(msg.contains(needle), "expected {needle:?} in error: {msg}");
            }
            None => {
                result.expect("per-commit validation must drain cleanly");
            }
        }
    }

    #[rstest::rstest]
    #[case::ascending_with_snapshot_at_end(CommitOrdering::AscendingOrder, 1, "start_version")]
    #[case::descending_with_snapshot_at_start(CommitOrdering::DescendingOrder, 0, "end_version")]
    fn test_commits_errors_on_anchor_snapshot_mismatched(
        #[case] ordering: CommitOrdering,
        #[case] snapshot_version: Version,
        #[case] expected_anchor_name: &str,
    ) {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let table_root = url::Url::from_directory_path(path).unwrap();
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let range = CommitRange::builder_for(table_root.as_str(), 0)
            .with_end_version(1)
            .with_ordering(ordering)
            .build(engine.as_ref())
            .unwrap();
        let bad_snapshot = Snapshot::builder_for(table_root.as_str())
            .at_version(snapshot_version)
            .build(engine.as_ref())
            .unwrap();

        let err = range
            .commits(engine, Some(bad_snapshot), &[DeltaAction::Add])
            .err()
            .unwrap();
        assert!(matches!(
            err,
            Error::Kernel(KernelError::CommitRange(message)) if message.contains(expected_anchor_name)
        ));
    }

    #[test]
    fn test_commits_errors_on_snapshot_table_root_mismatch() {
        let (range, engine, _) = open_test_range_at(0);
        let other_path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-without-dv-small/")).unwrap();
        let other_table_root = url::Url::from_directory_path(other_path).unwrap();
        let other_snapshot = Snapshot::builder_for(other_table_root.as_str())
            .at_version(0)
            .build(engine.as_ref())
            .unwrap();

        let err = range
            .commits(engine, Some(other_snapshot), &[DeltaAction::Add])
            .err()
            .unwrap();
        assert!(matches!(
            err,
            Error::Kernel(KernelError::CommitRange(message)) if message.contains("table root")
        ));
    }

    #[test]
    fn test_commits_errors_on_empty_actions() {
        let (range, engine, anchor_snapshot) = open_test_range_at(0);
        let err = range
            .commits(engine, Some(anchor_snapshot), &[])
            .err()
            .unwrap();
        assert!(matches!(
            err,
            Error::Kernel(KernelError::CommitRange(message)) if message.contains("DeltaAction")
        ));
    }

    #[rstest::rstest]
    #[case::caller_requested_add_remove(
        &[DeltaAction::Add, DeltaAction::Remove],
        ["add", "remove"].into_iter().map(String::from).collect::<Vec<_>>(),
    )]
    #[case::caller_requested_with_protocol(
        &[DeltaAction::Add, DeltaAction::Remove, DeltaAction::Protocol],
        ["add", "remove", "protocol"].into_iter().map(String::from).collect::<Vec<_>>(),
    )]
    fn test_commits_emitted_schema_matches_caller_actions(
        #[case] actions: &[DeltaAction],
        #[case] expected_columns: Vec<String>,
    ) {
        let (range, engine, anchor_snapshot) = open_test_range_at(0);
        let mut saw_batch = false;
        for commit in range
            .commits(engine.clone(), Some(anchor_snapshot), actions)
            .unwrap()
        {
            let commit = commit.unwrap();
            for batch in commit.get_actions(engine.as_ref()).unwrap() {
                let batch = batch.unwrap();
                let arrow = batch
                    .any_ref()
                    .downcast_ref::<ArrowEngineData>()
                    .expect("default engine returns ArrowEngineData");
                let names = arrow
                    .record_batch()
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().to_string())
                    .collect::<Vec<_>>();
                assert_eq!(
                    names, expected_columns,
                    "emitted schema must match caller actions"
                );
                saw_batch = true;
            }
        }
        assert!(saw_batch, "expected at least one emitted batch");
    }

    // Collect the `Add` and `Remove` actions from `commit.get_actions()`.
    fn collect_adds_and_removes(
        commit: &CommitAction,
        engine: &dyn Engine,
    ) -> KernelResult<(Vec<Add>, Vec<Remove>)> {
        let mut add_visitor = AddVisitor::default();
        let mut remove_visitor = RemoveVisitor::default();
        for batch_res in commit.get_actions(engine)? {
            let batch = batch_res?;
            add_visitor.visit_rows_of(batch.as_ref())?;
            remove_visitor.visit_rows_of(batch.as_ref())?;
        }
        Ok((add_visitor.adds, remove_visitor.removes))
    }

    #[test]
    fn test_get_actions_returns_same_content_each_call() {
        let (range, engine, anchor_snapshot) = open_test_range_at(0);

        let actions = [DeltaAction::Add, DeltaAction::Remove];
        let mut iter = range
            .commits(engine.clone(), Some(anchor_snapshot), &actions)
            .unwrap();
        let commit = iter.next().expect("v=0 commit").unwrap();

        let first = collect_adds_and_removes(&commit, engine.as_ref()).unwrap();
        let second = collect_adds_and_removes(&commit, engine.as_ref()).unwrap();
        assert!(!first.0.is_empty(), "v=0 should yield at least one add");
        assert_eq!(
            first, second,
            "get_actions must yield identical content across calls",
        );
    }

    #[tokio::test]
    async fn snapshot_load_rejects_unsupported_reader_feature() {
        let v0 = format!("{}\n{}", UNSUPPORTED_PROTOCOL_LINE, VALID_METADATA_LINE,);
        let (engine, table_root) = engine_with_commits(&[(0, &v0)]).await;

        assert_result_error_with_message(
            Snapshot::builder_for(table_root)
                .at_version(0)
                .build(engine.as_ref()),
            "futureFeature",
        );
    }

    #[rstest::rstest]
    #[case::validates_first_commit_pm(
        vec![
            (0u64, format!("{}\n{}", VALID_PROTOCOL_LINE, VALID_METADATA_LINE)),
            (1, METADATA_CONFIG_CHANGE_LINE.to_string()),
        ],
        &[DeltaAction::Add, DeltaAction::Remove],
        false,
    )]
    #[case::rejects_unsupported_protocol(
        vec![(0u64, r#"{"protocol":{"minReaderVersion":99,"minWriterVersion":99}}"#.to_string())],
        &[DeltaAction::Add],
        true,
    )]
    #[case::skip_when_neither_pm(
        vec![(0u64, r#"{"commitInfo":{"timestamp":1000,"operation":"WRITE"}}"#.to_string())],
        &[DeltaAction::CommitInfo { read_schema: None }],
        false,
    )]
    #[tokio::test]
    async fn test_protocol_validation_is_commit_driven(
        #[case] commits: Vec<(u64, String)>,
        #[case] actions: &[DeltaAction],
        #[case] expects_unsupported: bool,
    ) {
        let commit_refs: Vec<(u64, &str)> = commits
            .iter()
            .map(|(v, body)| (*v, body.as_str()))
            .collect();
        let end_version = commit_refs.last().expect("at least one commit").0;
        let (engine, table_root) = engine_with_commits(&commit_refs).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(end_version)
            .build(engine.as_ref())
            .unwrap();

        let result = drain_commits(&range, engine, None, actions);
        if expects_unsupported {
            let err = result.expect_err("commit-driven validation must reject");
            assert!(
                matches!(err, Error::Kernel(KernelError::Unsupported(_))),
                "expected KernelError::Unsupported, got: {err:?}",
            );
        } else {
            result.expect("snapshot-less range must drain cleanly");
        }
    }

    #[rstest::rstest]
    #[case::partial_ascending(CommitOrdering::AscendingOrder, 1, false)]
    #[case::descending(CommitOrdering::DescendingOrder, 0, false)]
    #[case::seeded_descending(CommitOrdering::DescendingOrder, 0, true)]
    #[tokio::test]
    async fn test_commits_validate_retention_without_protocol(
        #[case] ordering: CommitOrdering,
        #[case] start_version: Version,
        #[case] with_snapshot: bool,
        #[values(
            "delta.logRetentionDuration",
            "delta.deletedFileRetentionDuration",
            "delta.setTransactionRetentionDuration"
        )]
        key: &str,
        #[values(false, true)] valid: bool,
    ) {
        // GIVEN: v1 changes only metadata, with the protocol outside the range or later in
        // iteration.
        let value = if valid {
            "interval 1 day 1 nanosecond"
        } else {
            "interval 30 days foo"
        };
        let mut metadata: serde_json::Value = serde_json::from_str(VALID_METADATA_LINE).unwrap();
        metadata["metaData"]["configuration"][key] = value.into();
        let v0 = format!("{VALID_PROTOCOL_LINE}\n{VALID_METADATA_LINE}");
        let v1 = metadata.to_string();
        let (engine, table_root) =
            engine_with_commits(&[(0, &v0), (1, &v1), (2, VALID_METADATA_LINE)]).await;
        let snapshot = with_snapshot.then(|| {
            Snapshot::builder_for(table_root)
                .at_version(2)
                .build(engine.as_ref())
                .unwrap()
        });
        let range = CommitRange::builder_for(table_root, start_version)
            .with_end_version(2)
            .with_ordering(ordering)
            .build(engine.as_ref())
            .unwrap();

        // WHEN: iteration encounters v1 without a protocol to build a full table configuration.
        let result = drain_commits(&range, engine, snapshot, &[DeltaAction::Metadata]);

        // THEN: every retention key retains its typed diagnostic, and stored nanos remain valid.
        if valid {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            let Error::Kernel(error) = &error else {
                panic!("unexpected commit error: {error}");
            };
            let KernelError::ParseIntervalError(actual) = error.without_backtrace() else {
                panic!("unexpected commit error: {error}");
            };
            assert_eq!(
                actual,
                &ParseIntervalError::InvalidProperty {
                    key: key.into(),
                    value: value.into(),
                    source: Box::new(ParseIntervalError::ParseIntError("foo".into())),
                }
            );
        }
    }

    #[tokio::test]
    async fn test_commits_descending_validates_each_commit_independently() {
        let v0 = format!("{}\n{}", UNSUPPORTED_PROTOCOL_LINE, VALID_METADATA_LINE,);
        let v1 = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":1}}"#;
        let (engine, table_root) = engine_with_commits(&[(0, &v0), (1, v1)]).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(1)
            .with_ordering(CommitOrdering::DescendingOrder)
            .build(engine.as_ref())
            .unwrap();

        let actions = [DeltaAction::Add, DeltaAction::Remove];
        let mut iter = range.commits(engine, None, &actions).unwrap();

        let v1_commit = iter.next().expect("v=1 commit").unwrap();
        assert_eq!(v1_commit.version(), 1);

        let v0_result = iter.next().expect("v=0 commit yield slot");
        match v0_result {
            Ok(_) => panic!("v=0 must reject during iter.next()"),
            Err(Error::Kernel(KernelError::Unsupported(msg))) => {
                assert!(msg.contains("futureFeature"), "got: {msg}")
            }
            Err(other) => panic!("expected KernelError::Unsupported, got: {other:?}"),
        }
    }

    pub(super) const ICT_PROTOCOL_LINE: &str = r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":["inCommitTimestamp"]}}"#;
    pub(super) const ICT_METADATA_ENABLED: &str = r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{"delta.enableInCommitTimestamps":"true"},"createdTime":1000}}"#;
    pub(super) const COMMIT_INFO_NO_ICT: &str =
        r#"{"commitInfo":{"timestamp":0,"operation":"WRITE"}}"#;

    fn ict_metadata_enabled_at(enablement_version: Version, enablement_ts: i64) -> String {
        format!(
            r#"{{"metaData":{{"id":"00000000-0000-0000-0000-000000000000","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[]}}","partitionColumns":[],"configuration":{{"delta.enableInCommitTimestamps":"true","delta.inCommitTimestampEnablementVersion":"{enablement_version}","delta.inCommitTimestampEnablementTimestamp":"{enablement_ts}"}},"createdTime":2000}}}}"#
        )
    }

    pub(super) fn commit_info_with_ict(ts: i64) -> String {
        format!(
            r#"{{"commitInfo":{{"inCommitTimestamp":{ts},"timestamp":0,"operation":"WRITE"}}}}"#
        )
    }

    /// Gives `field` the column mapping ID `id` and the physical name `physical_name`.
    #[cfg(feature = "declarative-cdf-in-dev")]
    fn mapped_as(field: StructField, id: i64, physical_name: &str) -> StructField {
        field.with_metadata([
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(id),
            ),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String(physical_name.to_string()),
            ),
        ])
    }

    /// Gives `field` the column mapping ID `id` and a physical name derived from it.
    #[cfg(feature = "declarative-cdf-in-dev")]
    pub(super) fn mapped(field: StructField, id: i64) -> StructField {
        mapped_as(field, id, &format!("col-{id}"))
    }

    /// A nullable INTEGER field with the column mapping ID `id` that the table's data files
    /// store as `physical_name`.
    #[cfg(feature = "declarative-cdf-in-dev")]
    pub(super) fn stored_as(name: &str, id: i64, physical_name: &str) -> StructField {
        mapped_as(
            StructField::nullable(name, DataType::INTEGER),
            id,
            physical_name,
        )
    }

    /// A nullable INTEGER field with the column mapping ID `id`.
    #[cfg(feature = "declarative-cdf-in-dev")]
    pub(super) fn mapped_int(name: &str, id: i64) -> StructField {
        mapped(StructField::nullable(name, DataType::INTEGER), id)
    }

    #[derive(Clone, Copy)]
    enum ExpectedTs {
        /// Expect exactly this in-commit timestamp.
        Ict(i64),
        /// Expect the commit file's `last_modified`.
        FileModified,
    }

    #[rstest::rstest]
    #[case::ict_never_enabled(
        vec![
            (0u64, format!("{}\n{}", VALID_PROTOCOL_LINE, VALID_METADATA_LINE)),
            (1, COMMIT_INFO_NO_ICT.to_string()),
        ],
        Some(0),
        CommitOrdering::AscendingOrder,
        vec![(0, ExpectedTs::FileModified), (1, ExpectedTs::FileModified)],
    )]
    #[case::ict_enabled_from_creation(
        vec![(0u64, format!("{}\n{}\n{}", commit_info_with_ict(555_000), ICT_PROTOCOL_LINE, ICT_METADATA_ENABLED))],
        Some(0),
        CommitOrdering::AscendingOrder,
        vec![(0, ExpectedTs::Ict(555_000))],
    )]
    #[case::ict_enabled_mid_range(
        vec![
            (0u64, format!("{}\n{}", VALID_PROTOCOL_LINE, VALID_METADATA_LINE)),
            (1, format!("{}\n{}\n{}", commit_info_with_ict(700_000), ICT_PROTOCOL_LINE, ict_metadata_enabled_at(1, 700_000))),
            (2, commit_info_with_ict(800_000)),
        ],
        Some(0),
        CommitOrdering::AscendingOrder,
        vec![(0, ExpectedTs::FileModified), (1, ExpectedTs::Ict(700_000)), (2, ExpectedTs::Ict(800_000))],
    )]
    #[case::ict_enablement_check(
        vec![
            (0u64, format!("{}\n{}", VALID_PROTOCOL_LINE, VALID_METADATA_LINE)),
            (1, COMMIT_INFO_NO_ICT.to_string()),
            (2, format!("{}\n{}\n{}", commit_info_with_ict(800_000), ICT_PROTOCOL_LINE, ict_metadata_enabled_at(2, 800_000))),
        ],
        Some(2),
        CommitOrdering::DescendingOrder,
        vec![(0, ExpectedTs::FileModified), (1, ExpectedTs::FileModified), (2, ExpectedTs::Ict(800_000))],
    )]
    #[case::best_effort_present_ict(
        vec![
            (0u64, commit_info_with_ict(111_000)),
            (1, commit_info_with_ict(222_000)),
        ],
        None,
        CommitOrdering::AscendingOrder,
        vec![(0, ExpectedTs::Ict(111_000)), (1, ExpectedTs::Ict(222_000))],
    )]
    #[case::best_effort_absent_ict(
        vec![(0u64, COMMIT_INFO_NO_ICT.to_string())],
        None,
        CommitOrdering::AscendingOrder,
        vec![(0, ExpectedTs::FileModified)],
    )]
    #[tokio::test]
    async fn test_timestamp_resolution(
        #[case] commits: Vec<(u64, String)>,
        #[case] snapshot_version: Option<Version>,
        #[case] ordering: CommitOrdering,
        #[case] expected: Vec<(Version, ExpectedTs)>,
    ) {
        let commit_refs: Vec<(u64, &str)> = commits
            .iter()
            .map(|(v, body)| (*v, body.as_str()))
            .collect();
        let end_version = commit_refs.iter().map(|(v, _)| *v).max().unwrap();
        let (engine, table_root) = engine_with_commits(&commit_refs).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(end_version)
            .with_ordering(ordering)
            .build(engine.as_ref())
            .unwrap();

        let mtimes: HashMap<Version, i64> = range
            .commit_files
            .iter()
            .map(|f| (f.version, f.location.last_modified))
            .collect();

        let snapshot = snapshot_version.map(|v| {
            Snapshot::builder_for(table_root)
                .at_version(v)
                .build(engine.as_ref())
                .unwrap()
        });

        let expected: HashMap<Version, ExpectedTs> = expected.into_iter().collect();
        let actions = [DeltaAction::Add, DeltaAction::Remove];
        for commit in range.commits(engine, snapshot, &actions).unwrap() {
            let commit = commit.unwrap();
            let version = commit.version();
            let want = match expected[&version] {
                ExpectedTs::Ict(ts) => ts,
                ExpectedTs::FileModified => mtimes[&version],
            };
            assert_eq!(commit.timestamp(), want, "timestamp for v={version}");
        }
    }

    #[tokio::test]
    async fn test_timestamp_errors_when_enabled_but_ict_missing() {
        // ICT enabled from creation, but the commit omits the mandatory inCommitTimestamp.
        let v0 = format!("{}\n{}", ICT_PROTOCOL_LINE, ICT_METADATA_ENABLED);
        let (engine, table_root) = engine_with_commits(&[(0, &v0)]).await;

        let range = CommitRange::builder_for(table_root, 0)
            .with_end_version(0)
            .build(engine.as_ref())
            .unwrap();
        let snapshot = Snapshot::builder_for(table_root)
            .at_version(0)
            .build(engine.as_ref())
            .unwrap();

        let actions = [DeltaAction::Add, DeltaAction::Remove];
        let err = drain_commits(&range, engine, Some(snapshot), &actions)
            .expect_err("missing in-commit timestamp must error");
        let msg = format!("{err}");
        assert!(msg.contains("in-commit timestamp"), "got: {msg}");
    }

    #[rstest::rstest]
    #[case::validated_ascending(true, CommitOrdering::AscendingOrder)]
    #[case::validated_descending(true, CommitOrdering::DescendingOrder)]
    #[case::relaxed_ascending(false, CommitOrdering::AscendingOrder)]
    #[tokio::test]
    async fn commit_actions_require_validation(
        #[case] validation: bool,
        #[case] ordering: CommitOrdering,
    ) {
        // GIVEN: a two-commit range with the requested ordering and validation mode.
        let (engine, table_root) =
            engine_with_commits(&[(0, VALID_PROTOCOL_LINE), (1, VALID_PROTOCOL_LINE)]).await;
        let range = CommitRange::builder_for(table_root, 0)
            .with_ordering(ordering)
            .with_commit_range_validation(validation)
            .build(engine.as_ref())
            .unwrap();
        // WHEN: request commit actions from the range.
        let commits = range.commits(engine, None, &[DeltaAction::Protocol]);

        // THEN: validated ranges return actions in order; relaxed ranges reject action reads.
        if validation {
            let versions: Vec<_> = commits.unwrap().map(|c| c.unwrap().version()).collect();
            let expected = if ordering == CommitOrdering::AscendingOrder {
                [0, 1]
            } else {
                [1, 0]
            };
            assert_eq!(versions, expected);
        } else {
            assert_result_error_with_message(
                commits,
                "Commit action iteration is not supported for this range",
            );
        }
    }

    #[rstest::rstest]
    #[case::unratified_successor(7, None)]
    #[case::ratified_successor(8, Some(7))]
    #[tokio::test]
    async fn test_relaxed_probe_respects_max_catalog_version(
        #[case] max_catalog_version: Version,
        #[case] missing_version: Option<Version>,
        #[values(false, true)] from_catalog: bool,
        #[values(false, true)] fail_on_data_loss: bool,
    ) {
        // GIVEN: v8 is the only evidence that v7 is missing, either in storage or in the catalog.
        let mut commits = vec![(5, VALID_PROTOCOL_LINE), (6, VALID_PROTOCOL_LINE)];
        if !from_catalog {
            commits.push((8, VALID_PROTOCOL_LINE));
        }
        let (engine, table_root) = engine_with_commits(&commits).await;
        let mut builder = CommitRange::builder_for(table_root, 5)
            .with_end_version(7)
            .with_max_catalog_version(max_catalog_version)
            .with_commit_range_validation(false)
            .with_fail_on_data_loss(fail_on_data_loss);
        if from_catalog {
            let tail = LogPath::staged_commit(
                Url::parse(table_root).unwrap(),
                "00000000000000000008.00000000-0000-4000-8000-000000000008.json",
                0,
                1,
            )
            .unwrap();
            builder = builder.with_log_tail(vec![tail], max_catalog_version);
        }
        // WHEN: read through the explicit end at v7.
        let mut files = builder.into_commit_files(engine.as_ref()).unwrap();

        // THEN: only a ratified successor proves the gap.
        assert_eq!(files.next().unwrap().unwrap().version, 5);
        assert_eq!(files.next().unwrap().unwrap().version, 6);
        match missing_version.filter(|_| fail_on_data_loss) {
            Some(expected) => {
                let error = files.next().unwrap().unwrap_err();
                assert!(
                    matches!(
                        error.without_backtrace(),
                        KernelError::CommitVersionGap { expected: missing, observed: 8 }
                            if *missing == expected
                    ),
                    "{error:?}"
                );
            }
            None => assert!(files.next().is_none()),
        }
        assert!(files.next().is_none());
    }

    #[rstest::rstest]
    #[case::start_present(&[7, 8], None)]
    #[case::start_missing(&[8], Some(8))]
    #[case::no_later_commit(&[], None)]
    #[tokio::test]
    async fn test_relaxed_reversed_range_with_partial_catalog_tail(
        #[case] versions: &[Version],
        #[case] expected_earliest: Option<Version>,
        #[values(false, true)] fail_on_data_loss: bool,
    ) {
        let commits: Vec<_> = versions.iter().map(|v| (*v, VALID_PROTOCOL_LINE)).collect();
        let (engine, table_root) = engine_with_commits(&commits).await;
        let tail = LogPath::staged_commit(
            Url::parse(table_root).unwrap(),
            "00000000000000000005.00000000-0000-4000-8000-000000000005.json",
            0,
            1,
        )
        .unwrap();
        // GIVEN: the catalog tail ends before the requested start of a reversed range.
        let builder = CommitRange::builder_for(table_root, 7)
            .with_end_version(5)
            .with_log_tail(vec![tail], 10)
            .with_commit_range_validation(false)
            .with_fail_on_data_loss(fail_on_data_loss);

        // WHEN: open the reversed range.
        let mut files = builder.into_commit_files(engine.as_ref()).unwrap();

        // THEN: there are no files; only a proven missing start can cause an error.
        match expected_earliest.filter(|_| fail_on_data_loss) {
            Some(expected) => {
                let error = files.next().unwrap().unwrap_err();
                assert!(matches!(
                    error.without_backtrace(),
                    KernelError::StartVersionNotFound { requested: 7, earliest }
                        if *earliest == expected
                ));
            }
            None => assert!(files.next().is_none()),
        }
        assert!(files.next().is_none());
    }

    #[rstest::rstest]
    #[case::contiguous(&[5, 6, 7], (5, Some(7)), &[5, 6, 7], &[5, 6, 7], None)]
    #[case::missing_start(
        &[6, 7], (5, Some(7)), &[6, 7], &[],
        Some(KernelError::StartVersionNotFound { requested: 5, earliest: 6 }),
    )]
    #[case::missing_interior(
        &[5, 7], (5, Some(7)), &[5, 7], &[5],
        Some(KernelError::CommitVersionGap { expected: 6, observed: 7 }),
    )]
    #[case::multiple_missing_versions(
        &[5, 9], (5, Some(7)), &[5], &[5],
        Some(KernelError::CommitVersionGap { expected: 6, observed: 9 }),
    )]
    #[case::proven_missing_tail(
        &[5, 6, 8], (5, Some(7)), &[5, 6], &[5, 6],
        Some(KernelError::CommitVersionGap { expected: 7, observed: 8 }),
    )]
    #[case::unproven_missing_tail(&[5, 6], (5, Some(7)), &[5, 6], &[5, 6], None)]
    #[case::only_beyond_end(
        &[8], (5, Some(7)), &[], &[],
        Some(KernelError::StartVersionNotFound { requested: 5, earliest: 8 }),
    )]
    #[case::empty_table_bounded(&[], (5, Some(7)), &[], &[], None)]
    #[case::empty_table_unbounded(&[], (5, None), &[], &[], None)]
    #[case::maximum_bounded(&[Version::MAX], (Version::MAX, Some(Version::MAX)), &[Version::MAX], &[Version::MAX], None)]
    #[case::empty_bounded(&[4], (5, Some(7)), &[], &[], None)]
    #[case::empty_unbounded(&[4], (5, None), &[], &[], None)]
    #[case::reversed_start_present(&[7, 9], (7, Some(5)), &[], &[], None)]
    #[case::reversed_start_only(&[7], (7, Some(5)), &[], &[], None)]
    #[case::reversed_empty(&[6], (7, Some(5)), &[], &[], None)]
    #[case::reversed_start_missing(
        &[8], (7, Some(5)), &[], &[],
        Some(KernelError::StartVersionNotFound { requested: 7, earliest: 8 }),
    )]
    #[case::gap_beyond_complete_range(&[5, 6, 7, 9], (5, Some(7)), &[5, 6, 7], &[5, 6, 7], None)]
    #[case::unbounded_interior(
        &[5, 6, 8, 9], (5, None), &[5, 6, 8, 9], &[5, 6],
        Some(KernelError::CommitVersionGap { expected: 7, observed: 8 }),
    )]
    #[case::unbounded_missing_start(
        &[7, 8], (5, None), &[7, 8], &[],
        Some(KernelError::StartVersionNotFound { requested: 5, earliest: 7 }),
    )]
    #[case::maximum_version(&[Version::MAX], (Version::MAX, None), &[Version::MAX], &[Version::MAX], None)]
    #[tokio::test]
    async fn test_relaxed_commit_files_reports_gaps_per_fail_on_data_loss(
        #[case] versions: &[Version],
        #[case] bounds: (Version, Option<Version>),
        #[case] in_range_versions: &[Version],
        #[case] yielded_before_error: &[Version],
        #[case] expected_err: Option<KernelError>,
        #[values(true, false)] fail_on_data_loss: bool,
    ) {
        // GIVEN: a relaxed range with the requested bounds and gap policy.
        let (start_version, end_version) = bounds;
        let commits: Vec<_> = versions.iter().map(|v| (*v, VALID_PROTOCOL_LINE)).collect();
        let (engine, table_root) = engine_with_commits(&commits).await;
        let builder = CommitRange::builder_for(table_root, start_version)
            .with_commit_range_validation(false)
            .with_fail_on_data_loss(fail_on_data_loss)
            .fold_with(end_version, CommitRangeBuilder::with_end_version);

        // WHEN: open the single-pass listing.
        let mut iter = builder.into_commit_files(engine.as_ref()).unwrap();

        // THEN: the iterator yields the requested versions and stops after the first proven gap.
        let (expected_versions, expected_err) = if fail_on_data_loss {
            (yielded_before_error, expected_err)
        } else {
            (in_range_versions, None)
        };

        let mut yielded = Vec::new();
        let mut first_err = None;
        for file in iter.by_ref() {
            match file {
                Ok(file) => {
                    assert!(file.version >= start_version);
                    assert!(end_version.is_none_or(|end| file.version <= end));
                    yielded.push(file.version);
                }
                Err(err) => {
                    first_err = Some(err);
                    break;
                }
            }
        }
        // The iterator is exhausted or fused after its first error.
        assert!(iter.next().is_none());
        assert!(iter.next().is_none());

        assert_eq!(yielded, expected_versions);
        match (&first_err, &expected_err) {
            (None, None) => {}
            (
                Some(KernelError::CommitVersionGap { expected, observed }),
                Some(KernelError::CommitVersionGap {
                    expected: first_missing,
                    observed: successor,
                }),
            ) => {
                assert_eq!((expected, observed), (first_missing, successor))
            }
            (
                Some(KernelError::StartVersionNotFound {
                    requested,
                    earliest,
                }),
                Some(KernelError::StartVersionNotFound {
                    requested: expected_requested,
                    earliest: expected_earliest,
                }),
            ) => assert_eq!(
                (requested, earliest),
                (expected_requested, expected_earliest)
            ),
            _ => panic!("expected error {expected_err:?}, got {first_err:?}"),
        }
    }

    #[rstest::rstest]
    #[case::schema(
        KernelError::schema("shares its physical name"),
        Some("Schema error: commit v=3: shares its physical name")
    )]
    #[case::interval(
        KernelError::ParseIntervalError(ParseIntervalError::InvalidProperty {
            key: "delta.logRetentionDuration".into(),
            value: "interval 30 days foo".into(),
            source: Box::new(ParseIntervalError::ParseIntError("foo".into())),
        }),
        None,
    )]
    fn version_context_preserves_typed_errors_and_backtraces(
        #[case] error: KernelError,
        #[case] versioned_message: Option<&str>,
        #[values(false, true)] with_backtrace: bool,
    ) {
        // GIVEN: a typed diagnostic, optionally wrapped in a captured backtrace.
        let kind = discriminant(error.without_backtrace());
        let expected_message = versioned_message
            .map(str::to_owned)
            .unwrap_or_else(|| error.to_string());
        let error = if with_backtrace {
            KernelError::Backtraced {
                source: Box::new(error),
                backtrace: Box::new(Backtrace::force_capture()),
            }
        } else {
            error
        };

        // WHEN: history processing adds commit-version context.
        let error = with_version_context(3, error);

        // THEN: structured interval diagnostics and the optional backtrace retain their kinds.
        assert_eq!(
            matches!(&error, KernelError::Backtraced { .. }),
            with_backtrace
        );
        assert_eq!(discriminant(error.without_backtrace()), kind);
        assert_eq!(error.without_backtrace().to_string(), expected_message);
    }
}
