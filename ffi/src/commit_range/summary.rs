//! Commit summaries of a commit range: what each of its commits did to the table.
//!
//! ```text
//! snapshot_table_state(snapshot)                       // -> SharedTableState
//! commit_range_visit_commit_summaries(range, engine, state, context, visitor)
//!     // or commit_range_visit_commit_summaries_from_version_zero(range, engine, context, visitor)
//!   -> visitor(context, summaries)                     // one call, every summary
//!   // returns the SharedTableState at the range's end version, the state before the next range
//! free_table_state(state)
//! ```
//!
//! The commits of a range apply to the state of the table at the version before the range. A
//! range that starts at version 0 has no version before it: use
//! [`commit_range_visit_commit_summaries_from_version_zero`], which takes no state. A range that
//! starts above version 0 cannot be summarized without the state before it. That state comes
//! from [`snapshot_table_state`], or from summarizing the range before: each call returns the
//! state after the commit at its range's end version, so consecutive ranges need a snapshot only
//! for the first of them.

use std::sync::Arc;

use delta_kernel::commit_range::{CommitRange, CommitSummary, SchemaChange, TableState};
use delta_kernel::schema::DataType;
use delta_kernel::{Engine, KernelError, KernelResult, Result};
use delta_kernel_ffi_macros::handle_descriptor;

use super::SharedCommitRange;
use crate::delta_types::{FfiColumnName, FfiStringArray, FfiStringMap, FfiStringMapEntry};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::{
    ExternResult, FfiSlice, IntoExternResult, KernelStringSlice, NullableCvoid, OptionalValue,
    SharedExternEngine, SharedSnapshot, kernel_string_slice,
};

/// An opaque, shared handle to the state of a table as of one version, which
/// [`commit_range_visit_commit_summaries`] takes as the state before a range. It comes from
/// [`snapshot_table_state`] or from summarizing the range before. The caller owns the handle and
/// must release it with [`free_table_state`].
#[handle_descriptor(target=TableState, mutable=false, sized=true)]
pub struct SharedTableState;

/// What one commit of a range did to its table. `None` means that the fact is unknown; it never
/// means zero or false.
///
/// Every commit reports what it changed relative to the table before it. For version 0 that is
/// an empty table: `schema_changes` adds every top-level column, and
/// `partition_columns_changed` is true if the table is partitioned. No data file is older than
/// that commit.
#[repr(C)]
pub struct FfiCommitSummary {
    /// The commit's version.
    pub version: u64,
    /// The commit's timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// The logical names of the table's partition columns as of the commit.
    pub partition_columns: FfiStringArray,
    /// Whether the commit changed the partition columns: their names or their order. Under
    /// column mapping, the change may be a rename of a partition column, which leaves the layout
    /// of the data files as it was.
    pub partition_columns_changed: bool,
    /// Whether row tracking is enabled on the table as of the commit.
    pub row_tracking_enabled: bool,
    /// The changes the commit made to the table's schema, which is empty if it made none. If
    /// earlier data files may no longer be readable as the table's columns after the commit, it
    /// reports every top-level column as dropped and added.
    pub schema_changes: FfiSlice<FfiSchemaChange>,
    /// Whether the commit changed the table's data: it added or removed a file that does. On a
    /// table with adaptive metadata as of the commit, the commit itself records it, and this is
    /// `None` if the commit does not. On any other table, this is never `None`.
    pub has_data_change: OptionalValue<bool>,
    /// The number of files the commit added, whether or not they change the table's data. This
    /// is `None` only on a table with adaptive metadata as of the commit, for a commit whose
    /// `commitInfo` points at a manifest commit with its content root at the commit's own
    /// version. Such a commit records its file changes only in the table's adaptive metadata
    /// tree, which Kernel does not read for a summary.
    pub num_added_files: OptionalValue<i64>,
    /// The number of files the commit removed, whether or not they change the table's data, or
    /// `None` under the same condition as `num_added_files`.
    pub num_removed_files: OptionalValue<i64>,
    /// The commit's operation name as its writer recorded it.
    pub operation: OptionalValue<KernelStringSlice>,
    /// The operation's metrics as its writer recorded them, by name and unparsed.
    pub operation_metrics: OptionalValue<FfiStringMap>,
}

/// What a [`FfiSchemaChange`] changed.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum FfiSchemaChangeKind {
    /// A field was added to a struct.
    AddColumn = 0,
    /// A field was dropped.
    DropColumn = 1,
    /// A field was renamed.
    RenameColumn = 2,
    /// The type of a field, array element, map key, or map value changed.
    ChangeColumnType = 3,
    /// A field, array element, or map value became nullable.
    SetNullable = 4,
    /// A field, array element, or map value became not nullable.
    SetNotNull = 5,
}

/// One change that a commit made to the schema of its table. A field that only some kinds of
/// change have is `None` for the other kinds.
#[repr(C)]
pub struct FfiSchemaChange {
    /// What changed.
    pub kind: FfiSchemaChangeKind,
    /// The path of the changed field, in the field names from before the commit. For
    /// `AddColumn` it is the path of the struct that received the field, followed by the name
    /// of the added field. The path segments `element`, `key`, and `value` address the element
    /// of an array and the key and value of a map.
    pub column: FfiColumnName,
    /// The field's name after a `RenameColumn`.
    pub new_name: OptionalValue<KernelStringSlice>,
    /// The type before a `ChangeColumnType` as Delta type JSON.
    pub old_data_type: OptionalValue<KernelStringSlice>,
    /// The type after a `ChangeColumnType` as Delta type JSON.
    pub new_data_type: OptionalValue<KernelStringSlice>,
    /// Whether the field that an `AddColumn` added is nullable.
    pub nullable: OptionalValue<bool>,
}

/// Receives every summary once, in the range's ordering. Before returning, copy any values needed
/// after the callback.
pub type CommitSummariesVisitor =
    extern "C" fn(context: NullableCvoid, summaries: FfiSlice<FfiCommitSummary>);

/// Returns the state of the table of `snapshot` as of the snapshot's version.
///
/// The returned handle does not borrow from `snapshot`.
///
/// # Safety
///
/// Caller is responsible for passing a valid handle, which is borrowed for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_table_state(
    snapshot: Handle<SharedSnapshot>,
) -> Handle<SharedTableState> {
    let snapshot = unsafe { snapshot.as_ref() };
    Arc::new(snapshot.table_state()).into()
}

/// Summarizes the commits of `commit_range`, which apply to `state_before_start`, and passes
/// every summary to `visitor` in one call, in the range's ordering.
///
/// `state_before_start` must be the state of the range's table at the version before the
/// range's start version, whatever the range's ordering. A range cannot be summarized without
/// it: what its first commit changed depends on the state before it. For a range that starts at
/// version 0, which has no version before it, use
/// [`commit_range_visit_commit_summaries_from_version_zero`].
///
/// Kernel reads the commits through a declarative plan, which the plan executor of `engine`
/// runs. All summaries are computed and converted before the callback, which runs exactly once
/// if this call succeeds and not at all otherwise. `context` is passed unchanged to `visitor` and
/// may be null. Everything that the callback receives is borrowed and expires when it returns:
/// copy what is needed afterwards.
///
/// On success, returns the state of the table after the commit at the range's end version, its
/// highest version, whatever the range's ordering. That is the state before the next range. It
/// borrows from none of the inputs; the caller owns it and must release it with
/// [`free_table_state`]. Returns `None` only if the range has no summary.
///
/// Returns a `CommitRangeError` if the range was built with commit range validation disabled,
/// if it starts at version 0, if the state belongs to another table or version, or if the
/// plan's result does not hold exactly one row for every commit of the range. Returns an error
/// if `engine` has no plan executor, if a commit of the range is invalid or one that Kernel
/// cannot read, or if a summary has no C representation.
///
/// # Safety
///
/// Caller is responsible for passing valid handles, which are borrowed for this call. The
/// callback must not free them, retain borrowed pointers, or unwind across the FFI boundary.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_visit_commit_summaries(
    commit_range: Handle<SharedCommitRange>,
    engine: Handle<SharedExternEngine>,
    state_before_start: Handle<SharedTableState>,
    context: NullableCvoid,
    visitor: CommitSummariesVisitor,
) -> ExternResult<OptionalValue<Handle<SharedTableState>>> {
    let result = catch_panic(|| {
        let commit_range = unsafe { commit_range.as_ref() };
        let engine = unsafe { engine.as_ref() }.engine();
        let state = unsafe { state_before_start.as_ref() };
        visit_commit_summaries_impl(commit_range, engine.as_ref(), Some(state), context, visitor)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Like [`commit_range_visit_commit_summaries`], for a range that starts at version 0, the first
/// commit of its table.
///
/// No version precedes that commit, so there is no state to pass. The commit creates the table
/// and reports every top-level column of its schema as added.
///
/// Returns a `CommitRangeError` if the range does not start at version 0, and otherwise the
/// results and errors of [`commit_range_visit_commit_summaries`].
///
/// # Safety
///
/// Caller is responsible for passing valid handles, which are borrowed for this call. The
/// callback must not free them, retain borrowed pointers, or unwind across the FFI boundary.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_visit_commit_summaries_from_version_zero(
    commit_range: Handle<SharedCommitRange>,
    engine: Handle<SharedExternEngine>,
    context: NullableCvoid,
    visitor: CommitSummariesVisitor,
) -> ExternResult<OptionalValue<Handle<SharedTableState>>> {
    let result = catch_panic(|| {
        let commit_range = unsafe { commit_range.as_ref() };
        let engine = unsafe { engine.as_ref() }.engine();
        visit_commit_summaries_impl(commit_range, engine.as_ref(), None, context, visitor)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Releases a table state.
///
/// # Safety
///
/// Caller is responsible for passing a valid handle, which must not be used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_table_state(state: Handle<SharedTableState>) {
    unsafe { state.drop_handle() };
}

fn visit_commit_summaries_impl(
    commit_range: &CommitRange,
    engine: &dyn Engine,
    state_before_start: Option<&TableState>,
    context: NullableCvoid,
    visitor: CommitSummariesVisitor,
) -> Result<OptionalValue<Handle<SharedTableState>>> {
    let summaries = commit_range.commit_summaries(engine, state_before_start)?;
    let backing = CommitSummariesBacking::try_new(&summaries)?;
    // The end version is the highest one, whichever end of the range's ordering it is at.
    let state_at_end = summaries
        .iter()
        .find(|summary| summary.version() == commit_range.end_version())
        .map(|summary| Arc::new(summary.table_state().clone()));
    // `summaries` and `backing` own everything that the records borrow until the callback
    // returns.
    visitor(context, unsafe { FfiSlice::new_unsafe(&backing.records) });
    Ok(state_at_end.map(Handle::from).into())
}

/// Owns the C-layout records of a list of summaries, and the arrays that the records address,
/// while borrowing the summaries' payloads.
struct CommitSummariesBacking<'a> {
    records: Vec<FfiCommitSummary>,
    /// Keeps the arrays that `records` address alive.
    _summaries: Vec<SummaryBacking<'a>>,
}

impl<'a> CommitSummariesBacking<'a> {
    fn try_new(summaries: &'a [CommitSummary]) -> KernelResult<Self> {
        let summaries: Vec<_> = summaries
            .iter()
            .map(SummaryBacking::try_new)
            .collect::<KernelResult<_>>()?;
        Ok(Self {
            records: summaries
                .iter()
                .map(SummaryBacking::as_ffi)
                .collect::<KernelResult<_>>()?,
            _summaries: summaries,
        })
    }
}

/// Owns the arrays that the record of one summary addresses.
struct SummaryBacking<'a> {
    source: &'a CommitSummary,
    partition_columns: Vec<KernelStringSlice>,
    operation_metrics: Option<Vec<FfiStringMapEntry>>,
    schema_changes: Vec<FfiSchemaChange>,
    /// Keeps the paths and types that `schema_changes` address alive.
    _schema_change_backing: Vec<SchemaChangeBacking<'a>>,
}

impl<'a> SummaryBacking<'a> {
    fn try_new(source: &'a CommitSummary) -> KernelResult<Self> {
        let backing: Vec<_> = source
            .schema_changes()
            .iter()
            .map(SchemaChangeBacking::try_new)
            .collect::<KernelResult<_>>()?;
        let schema_changes = backing
            .iter()
            .map(SchemaChangeBacking::as_ffi)
            .collect::<KernelResult<_>>()?;
        let partition_columns = source.table_state().partition_columns();
        Ok(Self {
            source,
            partition_columns: partition_columns
                .iter()
                .map(|column| kernel_string_slice!(column))
                .collect(),
            // The retained source reference keeps the borrowed map payloads alive.
            operation_metrics: source
                .operation_metrics()
                .map(|metrics| unsafe { FfiStringMapEntry::from_map_unsafe(metrics) }),
            schema_changes,
            _schema_change_backing: backing,
        })
    }

    /// Returns a record borrowing this backing storage and its source.
    fn as_ffi(&self) -> KernelResult<FfiCommitSummary> {
        let state = self.source.table_state();
        Ok(FfiCommitSummary {
            version: self.source.version(),
            timestamp: self.source.timestamp(),
            partition_columns: unsafe { FfiSlice::new_unsafe(&self.partition_columns) },
            partition_columns_changed: self.source.partition_columns_changed(),
            row_tracking_enabled: state.is_row_tracking_enabled()?,
            schema_changes: unsafe { FfiSlice::new_unsafe(&self.schema_changes) },
            has_data_change: self.source.has_data_change().into(),
            num_added_files: self.source.num_added_files().into(),
            num_removed_files: self.source.num_removed_files().into(),
            operation: self
                .source
                .operation()
                .map(|operation| kernel_string_slice!(operation))
                .into(),
            operation_metrics: self
                .operation_metrics
                .as_deref()
                .map(|metrics| unsafe { FfiSlice::new_unsafe(metrics) })
                .into(),
        })
    }
}

/// Owns what the record of one schema change addresses and the change does not hold itself.
struct SchemaChangeBacking<'a> {
    source: &'a SchemaChange,
    column: Vec<KernelStringSlice>,
    /// The types before and after a [`SchemaChange::ChangeColumnType`] as Delta type JSON.
    data_types: Option<(String, String)>,
}

impl<'a> SchemaChangeBacking<'a> {
    fn try_new(source: &'a SchemaChange) -> KernelResult<Self> {
        let type_json = |data_type: &DataType| {
            serde_json::to_string(data_type).map_err(|error| {
                KernelError::generic(format!("Cannot serialize a data type: {error}"))
            })
        };
        let data_types = match source {
            SchemaChange::ChangeColumnType {
                old_type, new_type, ..
            } => Some((type_json(old_type)?, type_json(new_type)?)),
            _ => None,
        };
        let path = source.column().path().iter();
        Ok(Self {
            source,
            column: path.map(|segment| kernel_string_slice!(segment)).collect(),
            data_types,
        })
    }

    /// Returns a record borrowing this backing storage and its source.
    fn as_ffi(&self) -> KernelResult<FfiSchemaChange> {
        let kind = match self.source {
            SchemaChange::AddColumn { .. } => FfiSchemaChangeKind::AddColumn,
            SchemaChange::DropColumn { .. } => FfiSchemaChangeKind::DropColumn,
            SchemaChange::RenameColumn { .. } => FfiSchemaChangeKind::RenameColumn,
            SchemaChange::ChangeColumnType { .. } => FfiSchemaChangeKind::ChangeColumnType,
            SchemaChange::SetNullable { .. } => FfiSchemaChangeKind::SetNullable,
            SchemaChange::SetNotNull { .. } => FfiSchemaChangeKind::SetNotNull,
            // A kind of change that a later version of Kernel reports.
            other => {
                return Err(KernelError::internal_error(format!(
                    "Schema change {other:?} has no FFI representation"
                )));
            }
        };
        let new_name = match self.source {
            SchemaChange::RenameColumn { new_name, .. } => Some(kernel_string_slice!(new_name)),
            _ => None,
        };
        let nullable = match self.source {
            SchemaChange::AddColumn { nullable, .. } => Some(*nullable),
            _ => None,
        };
        let data_types = self.data_types.as_ref();
        Ok(FfiSchemaChange {
            kind,
            column: FfiColumnName {
                path: unsafe { FfiSlice::new_unsafe(&self.column) },
            },
            new_name: new_name.into(),
            old_data_type: data_types
                .map(|(old_type, _)| kernel_string_slice!(old_type))
                .into(),
            new_data_type: data_types
                .map(|(_, new_type)| kernel_string_slice!(new_type))
                .into(),
            nullable: nullable.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use delta_kernel::Snapshot;
    use delta_kernel::commit_range::CommitOrdering;
    use delta_kernel::engine::sync::SyncEngine;
    use delta_kernel::expressions::ColumnName;
    use delta_kernel::object_store::memory::InMemory;
    use rstest::rstest;
    use test_utils::add_commit;

    use super::*;
    use crate::commit_range::{
        commit_range_builder_build, commit_range_builder_for,
        commit_range_builder_with_end_version, free_commit_range,
    };
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains, ok_or_panic,
    };
    use crate::{TryFromStringSlice as _, engine_to_handle, free_engine, free_snapshot};

    const TABLE_ROOT: &str = "memory:///";
    const CREATE: &str = concat!(
        r#"{"commitInfo":{"timestamp":0,"operation":"CREATE TABLE"}}"#,
        "\n",
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        "\n",
        r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{"delta.appendOnly":"false"},"createdTime":1000}}"#,
    );
    const ADD_COLUMN: &str = r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"value\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1000}}"#;
    const WRITE: &str = concat!(
        r#"{"commitInfo":{"timestamp":0,"operation":"WRITE","operationMetrics":{"numOutputRows":"3"}}}"#,
        "\n",
        r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1,"dataChange":true}}"#,
    );

    /// Creates a table partitioned by `p` with row tracking enabled.
    const CREATE_PARTITIONED_WITH_ROW_TRACKING: &str = concat!(
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["rowTracking","domainMetadata"]}}"#,
        "\n",
        r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":["p"],"configuration":{"delta.enableRowTracking":"true"},"createdTime":1000}}"#,
    );
    const WRITE_PARTITION: &str = r#"{"add":{"path":"p=x/a","partitionValues":{"p":"x"},"size":1,"modificationTime":1,"dataChange":true}}"#;
    /// Removes the partition column `p` from the partition columns and disables row tracking.
    const UNPARTITION_WITHOUT_ROW_TRACKING: &str = r#"{"metaData":{"id":"00000000-0000-0000-0000-000000000000","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1000}}"#;

    /// An engine with a plan executor over a table whose commits are `commits`, and the range
    /// from `start_version` to the last of them.
    async fn setup(
        commits: &[&str],
        start_version: u64,
    ) -> (Handle<SharedExternEngine>, Handle<SharedCommitRange>) {
        let store = Arc::new(InMemory::new());
        for (version, commit) in commits.iter().enumerate() {
            add_commit(
                TABLE_ROOT,
                store.as_ref(),
                version as u64,
                commit.to_string(),
            )
            .await
            .unwrap();
        }
        let engine = engine_to_handle(
            Arc::new(SyncEngine::new_with_store(store)),
            TEST_ERROR_ALLOCATORS,
        );
        let range = unsafe {
            let builder = ok_or_panic(commit_range_builder_for(
                kernel_string_slice!(TABLE_ROOT),
                start_version,
                engine.shallow_copy(),
            ));
            let builder = commit_range_builder_with_end_version(builder, commits.len() as u64 - 1);
            ok_or_panic(commit_range_builder_build(builder))
        };
        (engine, range)
    }

    /// The state of the test table at `version`.
    fn state_at(engine: &Handle<SharedExternEngine>, version: u64) -> Handle<SharedTableState> {
        let engine = unsafe { engine.as_ref() }.engine();
        let snapshot: Handle<SharedSnapshot> = Snapshot::builder_for(TABLE_ROOT)
            .at_version(version)
            .build(engine.as_ref())
            .unwrap()
            .into();
        unsafe {
            let state = snapshot_table_state(snapshot.shallow_copy());
            free_snapshot(snapshot);
            state
        }
    }

    /// Summarizes `range`, whose commits apply to `state` or, without one, start at version 0,
    /// and releases `state`. Returns the result and what the visitor received.
    fn summarize(
        range: &Handle<SharedCommitRange>,
        engine: &Handle<SharedExternEngine>,
        state: Option<Handle<SharedTableState>>,
    ) -> (
        ExternResult<OptionalValue<Handle<SharedTableState>>>,
        Visits,
    ) {
        let mut visits = Visits::default();
        let context = Some(std::ptr::NonNull::from(&mut visits).cast());
        let result = unsafe {
            match state {
                Some(state) => {
                    let result = commit_range_visit_commit_summaries(
                        range.shallow_copy(),
                        engine.shallow_copy(),
                        state.shallow_copy(),
                        context,
                        copy_summaries,
                    );
                    free_table_state(state);
                    result
                }
                None => commit_range_visit_commit_summaries_from_version_zero(
                    range.shallow_copy(),
                    engine.shallow_copy(),
                    context,
                    copy_summaries,
                ),
            }
        };
        (result, visits)
    }

    /// Summarizes `range` like [`summarize`], which must succeed. Returns a copy of what the
    /// visitor received in its one call and the state at the range's end version.
    fn visit(
        range: &Handle<SharedCommitRange>,
        engine: &Handle<SharedExternEngine>,
        state: Option<Handle<SharedTableState>>,
    ) -> (Vec<VisitedSummary>, Handle<SharedTableState>) {
        let (result, mut visits) = summarize(range, engine, state);
        let OptionalValue::Some(state_at_end) = ok_or_panic(result) else {
            panic!("a range with summaries has a state at its end version");
        };
        // The visitor receives every summary in a single call.
        assert_eq!(visits.calls.len(), 1);
        (visits.calls.remove(0), state_at_end)
    }

    fn version(state: &Handle<SharedTableState>) -> u64 {
        unsafe { state.as_ref() }.version()
    }

    /// A copy of what a record of a schema change holds.
    #[derive(Debug, PartialEq)]
    struct VisitedChange {
        kind: FfiSchemaChangeKind,
        column: Vec<String>,
        new_name: Option<String>,
        data_types: Option<(String, String)>,
        nullable: Option<bool>,
    }

    impl VisitedChange {
        /// A change of `kind` to `column` without a field that only some kinds have.
        fn new(kind: FfiSchemaChangeKind, column: &[&str]) -> Self {
            Self {
                kind,
                column: column.iter().map(|segment| segment.to_string()).collect(),
                new_name: None,
                data_types: None,
                nullable: None,
            }
        }

        /// A nullable column `column` that was added.
        fn added(column: &[&str]) -> Self {
            Self {
                nullable: Some(true),
                ..Self::new(FfiSchemaChangeKind::AddColumn, column)
            }
        }
    }

    /// A copy of what a record of a summary holds.
    #[derive(Debug, PartialEq)]
    struct VisitedSummary {
        version: u64,
        timestamp: i64,
        partition_columns: Vec<String>,
        partition_columns_changed: bool,
        row_tracking_enabled: bool,
        schema_changes: Vec<VisitedChange>,
        has_data_change: Option<bool>,
        num_added_files: Option<i64>,
        num_removed_files: Option<i64>,
        operation: Option<String>,
        operation_metrics: Option<Vec<(String, String)>>,
    }

    /// What a visitor received: a copy of the records of every call.
    #[derive(Default)]
    struct Visits {
        calls: Vec<Vec<VisitedSummary>>,
    }

    fn string(slice: &KernelStringSlice) -> String {
        unsafe { String::try_from_slice(slice) }.unwrap()
    }

    fn strings(slice: &FfiStringArray) -> Vec<String> {
        unsafe { slice.as_ref() }.iter().map(string).collect()
    }

    fn option<T, U>(value: &OptionalValue<T>, read: impl Fn(&T) -> U) -> Option<U> {
        match value {
            OptionalValue::Some(value) => Some(read(value)),
            OptionalValue::None => None,
        }
    }

    fn visited_change(change: &FfiSchemaChange) -> VisitedChange {
        let old_data_type = option(&change.old_data_type, string);
        VisitedChange {
            kind: change.kind,
            column: strings(&change.column.path),
            new_name: option(&change.new_name, string),
            data_types: old_data_type.zip(option(&change.new_data_type, string)),
            nullable: option(&change.nullable, |value| *value),
        }
    }

    /// Copies the summaries of this call into the [`Visits`] that `context` points at.
    extern "C" fn copy_summaries(context: NullableCvoid, summaries: FfiSlice<FfiCommitSummary>) {
        let visits = unsafe { context.unwrap().cast::<Visits>().as_mut() };
        let mut visited = Vec::new();
        for summary in unsafe { summaries.as_ref() } {
            let schema_changes = unsafe { summary.schema_changes.as_ref() };
            visited.push(VisitedSummary {
                version: summary.version,
                timestamp: summary.timestamp,
                partition_columns: strings(&summary.partition_columns),
                partition_columns_changed: summary.partition_columns_changed,
                row_tracking_enabled: summary.row_tracking_enabled,
                schema_changes: schema_changes.iter().map(visited_change).collect(),
                has_data_change: option(&summary.has_data_change, |value| *value),
                num_added_files: option(&summary.num_added_files, |value| *value),
                num_removed_files: option(&summary.num_removed_files, |value| *value),
                operation: option(&summary.operation, string),
                operation_metrics: option(&summary.operation_metrics, |metrics| {
                    let entries = unsafe { metrics.as_ref() }.iter();
                    Vec::from_iter(entries.map(|entry| (string(&entry.key), string(&entry.value))))
                }),
            });
        }
        visits.calls.push(visited);
    }

    #[tokio::test]
    async fn visitor_receives_one_summary_per_commit() {
        // GIVEN: the range over versions 1 and 2 of a table whose version 1 adds a column and
        // whose version 2 writes a file. The commits have no in-commit timestamp, so their
        // timestamps are those of their files, which the Rust API reports.
        let (engine, range) = setup(&[CREATE, ADD_COLUMN, WRITE], 1).await;
        let timestamps = {
            let engine = unsafe { engine.as_ref() }.engine();
            let snapshot = Snapshot::builder_for(TABLE_ROOT).at_version(0);
            let before = snapshot.build(engine.as_ref()).unwrap().table_state();
            let summaries =
                unsafe { range.as_ref() }.commit_summaries(engine.as_ref(), Some(&before));
            Vec::from_iter(summaries.unwrap().iter().map(CommitSummary::timestamp))
        };

        // WHEN: the range is summarized with the state at version 0
        let (visited, state_at_end) = visit(&range, &engine, Some(state_at(&engine, 0)));

        // THEN: the visitor receives one record per commit, in the range's order. The first
        // commit of the range adds a column, which the state before the range tells. The second
        // changes nothing. The table has neither partition columns nor row tracking.
        let added = VisitedChange::added(&["value"]);
        let expected = [
            VisitedSummary {
                version: 1,
                timestamp: timestamps[0],
                partition_columns: vec![],
                partition_columns_changed: false,
                row_tracking_enabled: false,
                schema_changes: vec![added],
                has_data_change: Some(false),
                num_added_files: Some(0),
                num_removed_files: Some(0),
                operation: None,
                operation_metrics: None,
            },
            VisitedSummary {
                version: 2,
                timestamp: timestamps[1],
                partition_columns: vec![],
                partition_columns_changed: false,
                row_tracking_enabled: false,
                schema_changes: vec![],
                has_data_change: Some(true),
                num_added_files: Some(1),
                num_removed_files: Some(0),
                operation: Some("WRITE".to_string()),
                operation_metrics: Some(vec![("numOutputRows".to_string(), "3".to_string())]),
            },
        ];
        assert_eq!(visited, expected);
        assert_eq!(version(&state_at_end), 2);

        unsafe {
            free_table_state(state_at_end);
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn state_at_the_end_of_a_range_is_the_state_before_the_next_range() {
        // GIVEN: the state returned by summarizing the range over version 1, which adds a
        // column. The range and the engine of that call are released: the state borrows from
        // none of the inputs of the call that returned it. The second range starts after the
        // first one, on a table with one more commit.
        let (engine, first) = setup(&[CREATE, ADD_COLUMN], 1).await;
        let (_, state) = visit(&first, &engine, Some(state_at(&engine, 0)));
        unsafe {
            free_commit_range(first);
            free_engine(engine);
        }
        let (engine, second) = setup(&[CREATE, ADD_COLUMN, WRITE], 2).await;

        // WHEN: the second range is summarized with that state
        let (visited, state_at_end) = visit(&second, &engine, Some(state));

        // THEN: the column that the first range added is part of the state, so it is not added
        // again, and the call returns the state at the second range's end version
        assert_eq!(visited.len(), 1);
        assert_eq!(visited[0].version, 2);
        assert_eq!(visited[0].schema_changes, []);
        assert_eq!(version(&state_at_end), 2);

        unsafe {
            free_table_state(state_at_end);
            free_commit_range(second);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn descending_range_returns_the_state_at_its_end_version() {
        // GIVEN: the descending range over versions 1 and 2. The FFI builder has no ordering
        // option, so the Rust API builds it.
        let (engine, ascending) = setup(&[CREATE, ADD_COLUMN, WRITE], 1).await;
        unsafe { free_commit_range(ascending) };
        let range: Handle<SharedCommitRange> = {
            let engine = unsafe { engine.as_ref() }.engine();
            let builder = CommitRange::builder_for(TABLE_ROOT, 1)
                .with_end_version(2)
                .with_ordering(CommitOrdering::DescendingOrder);
            Arc::new(builder.build(engine.as_ref()).unwrap()).into()
        };

        // WHEN: the range is summarized with the state at version 0
        let (visited, state_at_end) = visit(&range, &engine, Some(state_at(&engine, 0)));

        // THEN: the visitor receives the summary of the end version first, and its state is the
        // one returned
        let versions = Vec::from_iter(visited.iter().map(|summary| summary.version));
        assert_eq!(versions, [2, 1]);
        assert_eq!(version(&state_at_end), 2);

        unsafe {
            free_table_state(state_at_end);
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn range_from_version_zero_reports_the_columns_that_the_first_commit_creates() {
        // GIVEN: the range over versions 0 and 1 of a table whose version 1 adds a column
        let (engine, range) = setup(&[CREATE, ADD_COLUMN], 0).await;

        // WHEN: the range is summarized with the state at version 0
        let (with_state, visits) = summarize(&range, &engine, Some(state_at(&engine, 0)));

        // THEN: no version precedes version 0, so that state cannot be the one before the range.
        // The call fails before it calls the visitor.
        assert!(visits.calls.is_empty());
        assert_extern_result_error_contains(
            with_state,
            FFIKernelError::CommitRangeError,
            "a commit range that starts at version 0 has no version before it",
        );

        // WHEN: the range is summarized without a state
        let (visited, state_at_end) = visit(&range, &engine, None);

        // THEN: the first commit adds the column that it creates the table with, and the second
        // commit adds one more
        let added = |name: &str| vec![VisitedChange::added(&[name])];
        let changes = Vec::from_iter(visited.into_iter().map(|summary| summary.schema_changes));
        assert_eq!(changes, [added("id"), added("value")]);
        assert_eq!(version(&state_at_end), 1);

        unsafe {
            free_table_state(state_at_end);
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn range_with_a_later_start_version_needs_the_state_before_it() {
        let (engine, range) = setup(&[CREATE, WRITE], 1).await;

        let (without_state, visits) = summarize(&range, &engine, None);

        // The call fails before it calls the visitor.
        assert!(visits.calls.is_empty());
        assert_extern_result_error_contains(
            without_state,
            FFIKernelError::CommitRangeError,
            "a commit range that starts at version 1 needs the table state at version 0",
        );
        unsafe {
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::duplicate_metadata(
        [ADD_COLUMN, ADD_COLUMN].join("\n"),
        FFIKernelError::InvalidProtocolError,
        "commit v=2: found 2 metaData actions"
    )]
    #[case::malformed_row_tracking(
        UNPARTITION_WITHOUT_ROW_TRACKING.replace(
            r#""configuration":{}"#,
            r#""configuration":{"delta.enableRowTracking":"broken"}"#,
        ),
        FFIKernelError::GenericError,
        "Invalid value 'broken' for table property 'delta.enableRowTracking'"
    )]
    #[tokio::test]
    async fn range_with_an_invalid_later_commit_calls_no_visitor(
        #[case] invalid: String,
        #[case] error_type: FFIKernelError,
        #[case] message: &str,
    ) {
        // GIVEN: version 1 is valid and version 2 has invalid actions or a malformed property.
        let (engine, range) = setup(
            &[
                CREATE_PARTITIONED_WITH_ROW_TRACKING,
                WRITE_PARTITION,
                &invalid,
            ],
            1,
        )
        .await;

        // WHEN: the range is summarized
        let (result, visits) = summarize(&range, &engine, Some(state_at(&engine, 0)));

        // THEN: the call fails before it calls the visitor, which does not receive the summary
        // of version 1 either
        assert!(visits.calls.is_empty());
        assert_extern_result_error_contains(result, error_type, message);
        unsafe {
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn every_commit_reports_its_partition_columns_and_row_tracking() {
        // GIVEN: a table that is created partitioned by `p` with row tracking enabled, then
        // writes a file, then drops the partition column and disables row tracking. Versions 1
        // and 2 report different values for whether the partition columns changed and whether
        // row tracking is enabled.
        let commits = [
            CREATE_PARTITIONED_WITH_ROW_TRACKING,
            WRITE_PARTITION,
            UNPARTITION_WITHOUT_ROW_TRACKING,
        ];
        let (engine, range) = setup(&commits, 0).await;

        // WHEN: the range over all commits is summarized
        let (visited, state_at_end) = visit(&range, &engine, None);

        // THEN: every record carries the partition columns, whether they changed, and whether
        // row tracking is enabled, as of its commit
        let reported = Vec::from_iter(visited.into_iter().map(|summary| {
            (
                summary.version,
                summary.partition_columns,
                summary.partition_columns_changed,
                summary.row_tracking_enabled,
            )
        }));
        let p = || vec!["p".to_string()];
        assert_eq!(
            reported,
            [
                (0, p(), true, true),
                (1, p(), false, true),
                (2, vec![], true, false)
            ]
        );

        unsafe {
            free_table_state(state_at_end);
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[test]
    fn every_kind_of_schema_change_has_its_own_kind_and_fields() {
        let column = || ColumnName::new(["list", "element"]);
        let changes = [
            SchemaChange::AddColumn {
                column: column(),
                nullable: false,
            },
            SchemaChange::DropColumn { column: column() },
            SchemaChange::RenameColumn {
                column: column(),
                new_name: "c".to_string(),
            },
            SchemaChange::ChangeColumnType {
                column: column(),
                old_type: DataType::INTEGER,
                new_type: DataType::LONG,
            },
            SchemaChange::SetNullable { column: column() },
            SchemaChange::SetNotNull { column: column() },
        ];

        let backing = Vec::from_iter(
            changes
                .iter()
                .map(|change| SchemaChangeBacking::try_new(change).unwrap()),
        );
        let records = backing
            .iter()
            .map(|change| visited_change(&change.as_ffi().unwrap()));

        let change = |kind| VisitedChange::new(kind, &["list", "element"]);
        let expected = [
            VisitedChange {
                nullable: Some(false),
                ..change(FfiSchemaChangeKind::AddColumn)
            },
            change(FfiSchemaChangeKind::DropColumn),
            VisitedChange {
                new_name: Some("c".to_string()),
                ..change(FfiSchemaChangeKind::RenameColumn)
            },
            VisitedChange {
                data_types: Some(("\"integer\"".to_string(), "\"long\"".to_string())),
                ..change(FfiSchemaChangeKind::ChangeColumnType)
            },
            change(FfiSchemaChangeKind::SetNullable),
            change(FfiSchemaChangeKind::SetNotNull),
        ];
        assert_eq!(Vec::from_iter(records), expected);
        // The kind values are part of the C interface, so they are spelled out here.
        let kinds = Vec::from_iter(expected.iter().map(|change| change.kind as i32));
        assert_eq!(kinds, [0, 1, 2, 3, 4, 5]);
    }
}
