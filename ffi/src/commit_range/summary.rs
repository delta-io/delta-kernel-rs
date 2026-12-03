//! Commit summaries of a commit range: build the summary plan, then validate its result.
//!
//! ```text
//! commit_range_get_commit_summary_plan(range, engine, snapshot_before_start)
//!     // or commit_range_get_commit_summary_plan_from_version_zero(range, engine)
//!     // -> SharedCommitSummaryPlan
//!   -> commit_summary_plan_get_plan(plan)  // -> proto bytes; engine executes them
//!   -> commit_summary_plan_validate_and_get_commit_summaries(plan, engine, rows, n)
//!     // consumes the plan -> ExclusiveEngineData of summaries
//! ```

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use delta_kernel::commit_range::{
    CommitRange, CommitSummary, CommitSummaryPlan, SchemaChange, TableState,
};
use delta_kernel::expressions::{ArrayData, MapData, Scalar, StructData};
use delta_kernel::schema::{ArrayType, DataType, MapType, SchemaRef, StructField, lazy_schema_ref};
use delta_kernel::{Engine, EngineData, KernelError, KernelResult, Operation, Result};
use delta_kernel_ffi_macros::handle_descriptor;

use super::SharedCommitRange;
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::{
    ExclusiveEngineData, ExternResult, IntoExternResult, KernelOwnedBytes, SharedExternEngine,
    SharedSnapshot,
};

/// An opaque, shared handle owning a [`CommitSummaryPlan`] produced by
/// [`commit_range_get_commit_summary_plan`] or
/// [`commit_range_get_commit_summary_plan_from_version_zero`]. The caller owns the handle and
/// must pass it to [`commit_summary_plan_validate_and_get_commit_summaries`], which consumes it,
/// or release it with [`free_commit_summary_plan`].
#[handle_descriptor(target=CommitSummaryPlan, mutable=false, sized=true)]
pub struct SharedCommitSummaryPlan;

/// What a schema change in the batch returned by
/// [`commit_summary_plan_validate_and_get_commit_summaries`] changed. The `kind` field of each
/// `schemaChanges` element holds the discriminant of one of these variants.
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
    /// A field became nullable.
    SetNullable = 4,
    /// A field became not nullable.
    SetNotNull = 5,
}

/// Builds the plan that summarizes the commits of `commit_range`, which apply to the state of
/// the table in `snapshot_before_start`.
///
/// `snapshot_before_start` must be the snapshot of the range's table at the version before the
/// range's start version, whatever the range's ordering. Kernel takes the state of the table
/// from it and does not keep the snapshot. A range cannot be summarized without it: what its
/// first commit changed depends on the state before it. For a range that starts at version 0,
/// which has no version before it, use
/// [`commit_range_get_commit_summary_plan_from_version_zero`].
///
/// The returned handle borrows from neither `commit_range` nor `snapshot_before_start`. Execute
/// the plan returned by [`commit_summary_plan_get_plan`], then pass its rows to
/// [`commit_summary_plan_validate_and_get_commit_summaries`].
///
/// Returns a `CommitRangeError` if the range was built with commit range validation disabled,
/// if it starts at version 0, or if the snapshot belongs to another table or version.
///
/// # Safety
///
/// Caller is responsible for passing valid handles. All are borrowed for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_get_commit_summary_plan(
    commit_range: Handle<SharedCommitRange>,
    engine: Handle<SharedExternEngine>,
    snapshot_before_start: Handle<SharedSnapshot>,
) -> ExternResult<Handle<SharedCommitSummaryPlan>> {
    let result = catch_panic(|| {
        let commit_range = unsafe { commit_range.as_ref() };
        let state = TableState::from_snapshot(unsafe { snapshot_before_start.as_ref() });
        get_commit_summary_plan_impl(commit_range, Some(state))
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Like [`commit_range_get_commit_summary_plan`], for a range that starts at version 0, the
/// first commit of its table.
///
/// No version precedes that commit, so there is no snapshot to pass. The commit creates the
/// table and reports every top-level column of its schema as added.
///
/// Returns a `CommitRangeError` if the range was built with commit range validation disabled,
/// or if it does not start at version 0.
///
/// # Safety
///
/// Caller is responsible for passing valid handles. All are borrowed for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_get_commit_summary_plan_from_version_zero(
    commit_range: Handle<SharedCommitRange>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<SharedCommitSummaryPlan>> {
    let result = catch_panic(|| {
        let commit_range = unsafe { commit_range.as_ref() };
        get_commit_summary_plan_impl(commit_range, None)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Returns the plan of `plan` as a proto-serialized `delta.kernel.operation.Operation` message
/// (a `QueryPlan`). The caller owns the buffer and must free it with
/// [`free_kernel_bytes`](crate::free_kernel_bytes).
///
/// # Safety
///
/// Caller is responsible for passing a valid handle, which is borrowed for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_summary_plan_get_plan(
    plan: Handle<SharedCommitSummaryPlan>,
) -> KernelOwnedBytes {
    // Encoding a plan that Kernel built cannot fail, so this export returns no `ExternResult`
    // and needs no `catch_panic`, like the other getters of this crate that cannot fail.
    let plan = unsafe { plan.as_ref() };
    Operation::QueryPlan(plan.plan().clone())
        .to_proto_bytes()
        .into()
}

/// Validates the rows that the plan of `plan` produced and returns one summary row per commit of
/// the range, in the range's ordering, as a single batch of engine data.
///
/// This call consumes `plan`, on success and on error: the caller must not use or free it
/// afterwards. A plan is validated at most once.
///
/// `plan_result` points to `plan_result_len` batches that together hold every row of the plan, in
/// any order. This call consumes every batch, on success and on error: the caller must not use or
/// free them afterwards. `plan_result` may be null only if `plan_result_len` is zero; otherwise
/// the call fails without touching it. The array itself stays owned by the caller; the pointer
/// is `*mut` because the handles are moved out of it.
///
/// The returned batch has these columns. A null value means that the fact is unknown. The batch
/// does not hold the table's schema as of each commit: a connector knows the schema that the
/// range starts from, and the schema changes tell what each commit did to it.
///
/// Every commit reports what it changed relative to the table before it. For version 0 that is
/// an empty table: `schemaChanges` adds every top-level column, and `partitionColumnsChanged` is
/// true if the table is partitioned. No data file is older than that commit.
///
/// | Column | Type | Meaning |
/// | :---- | :---- | :---- |
/// | `version` | long, not null | The commit's version. |
/// | `timestamp` | long, not null | The commit's timestamp in milliseconds since the epoch. |
/// | `partitionColumns` | array of string, not null | The partition columns as of the commit. |
/// | `partitionColumnsChanged` | boolean, not null | Whether the commit changed them. |
/// | `rowTrackingEnabled` | boolean, not null | Whether row tracking is enabled as of the commit. |
/// | `schemaChanges` | array of struct, not null | The commit's schema changes; see below. |
/// | `hasDataChange` | boolean | Whether the commit changed the table's data. |
/// | `numAddedFiles` | long | The number of files the commit added. |
/// | `numRemovedFiles` | long | The number of files the commit removed. |
/// | `operation` | string | The commit's operation name as its writer recorded it. |
/// | `operationMetrics` | map of string to string | The operation's metrics as recorded. |
///
/// Each `schemaChanges` element has a not-null integer `kind`, the discriminant of an
/// [`FfiSchemaChangeKind`], and a not-null `column`: the path of the changed field, in the
/// field names from before the commit. For `AddColumn` it is the path of the struct that
/// received the field, followed by the name of the added field. The path segments `element`,
/// `key`, and `value` address the element of an array and the key and value of a map.
/// `newName` is set for `RenameColumn`, `oldDataType` and `newDataType` (Delta type JSON) for
/// `ChangeColumnType`, and `nullable`, whether the added field is nullable, for `AddColumn`. A
/// commit after which earlier data files may no longer be readable as the table's columns
/// reports every top-level column as a `DropColumn` and an `AddColumn`.
///
/// The evaluation handler of `engine` creates the returned batch, so the batch has the data
/// format of that engine. The caller owns the returned handle and must release it with
/// [`free_engine_data`](crate::free_engine_data). An engine whose data is Arrow can instead
/// consume it with [`get_raw_arrow_data`](crate::engine_data::get_raw_arrow_data).
///
/// # Safety
///
/// Caller is responsible for passing a valid `plan` handle that no other code uses, a valid
/// `engine` handle, which is borrowed for this call, and a `plan_result` pointer that is null or
/// addresses `plan_result_len` valid engine data handles that no other code uses.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_summary_plan_validate_and_get_commit_summaries(
    plan: Handle<SharedCommitSummaryPlan>,
    engine: Handle<SharedExternEngine>,
    plan_result: *mut Handle<ExclusiveEngineData>,
    plan_result_len: usize,
) -> ExternResult<Handle<ExclusiveEngineData>> {
    let result = catch_panic(|| {
        // Take ownership of the plan and of every batch before anything else can fail.
        let plan = unsafe { plan.into_inner() };
        let batches = unsafe { take_batches(plan_result, plan_result_len) }?;
        let engine = unsafe { engine.as_ref() };
        // The plan is cloned only if the caller holds another reference to it, which the
        // contract of this call rules out.
        let plan = Arc::unwrap_or_clone(plan);
        validate_and_get_commit_summaries_impl(plan, engine.engine().as_ref(), batches)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Takes ownership of the `len` engine data handles at `ptr`.
///
/// # Errors
///
/// Returns an error when `len` is nonzero and `ptr` is null.
///
/// # Safety
///
/// For nonzero `len`, a `ptr` that is not null must address `len` valid engine data handles that
/// no other code uses.
unsafe fn take_batches(
    ptr: *mut Handle<ExclusiveEngineData>,
    len: usize,
) -> Result<Vec<Box<dyn EngineData>>> {
    if len > 0 && ptr.is_null() {
        return Err(KernelError::generic(format!(
            "plan_result is null but plan_result_len is {len}"
        ))
        .into());
    }
    Ok((0..len)
        .map(|index| unsafe { ptr.add(index).read().into_inner() })
        .collect())
}

/// Releases a commit summary plan that was not passed to
/// [`commit_summary_plan_validate_and_get_commit_summaries`], which consumes its plan.
///
/// # Safety
///
/// Caller is responsible for passing a valid handle, which must not be used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_commit_summary_plan(plan: Handle<SharedCommitSummaryPlan>) {
    unsafe { plan.drop_handle() };
}

fn get_commit_summary_plan_impl(
    commit_range: &CommitRange,
    before_start: Option<TableState>,
) -> Result<Handle<SharedCommitSummaryPlan>> {
    let plan = commit_range.get_commit_summary_plan(before_start)?;
    Ok(Arc::new(plan).into())
}

fn validate_and_get_commit_summaries_impl(
    plan: CommitSummaryPlan,
    engine: &dyn Engine,
    batches: Vec<Box<dyn EngineData>>,
) -> Result<Handle<ExclusiveEngineData>> {
    let summaries = plan.validate_and_get_commit_summaries(batches.into_iter().map(Ok))?;
    let rows: Vec<_> = summaries
        .iter()
        .map(summary_row)
        .collect::<KernelResult<_>>()?;
    let data = engine
        .evaluation_handler()
        .create_many(SUMMARY_BATCH_SCHEMA.clone(), rows)?;
    Ok(data.into())
}

static STRING_ARRAY: LazyLock<ArrayType> =
    LazyLock::new(|| ArrayType::new(DataType::STRING, false));
static STRING_MAP: LazyLock<MapType> =
    LazyLock::new(|| MapType::new(DataType::STRING, DataType::STRING, false));
static SCHEMA_CHANGE_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "kind": INTEGER,
    (StructField::not_null("column", STRING_ARRAY.clone())),
    nullable "newName": STRING,
    nullable "oldDataType": STRING,
    nullable "newDataType": STRING,
    nullable "nullable": BOOLEAN,
};
static SCHEMA_CHANGE_ARRAY: LazyLock<ArrayType> =
    LazyLock::new(|| ArrayType::new(SCHEMA_CHANGE_SCHEMA.clone(), false));

/// The schema of the batch returned by [`commit_summary_plan_validate_and_get_commit_summaries`].
static SUMMARY_BATCH_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "version": LONG,
    not_null "timestamp": LONG,
    (StructField::not_null("partitionColumns", STRING_ARRAY.clone())),
    not_null "partitionColumnsChanged": BOOLEAN,
    not_null "rowTrackingEnabled": BOOLEAN,
    (StructField::not_null("schemaChanges", SCHEMA_CHANGE_ARRAY.clone())),
    nullable "hasDataChange": BOOLEAN,
    nullable "numAddedFiles": LONG,
    nullable "numRemovedFiles": LONG,
    nullable "operation": STRING,
    (StructField::nullable("operationMetrics", STRING_MAP.clone())),
};

/// Converts `summary` to a row of [`SUMMARY_BATCH_SCHEMA`].
fn summary_row(summary: &CommitSummary) -> KernelResult<Vec<Scalar>> {
    let version = i64::try_from(summary.version()).map_err(|_| {
        KernelError::generic(format!(
            "Commit version {} exceeds i64::MAX",
            summary.version()
        ))
    })?;
    let partition_columns = summary.partition_columns().iter().cloned();
    let partition_columns = ArrayData::try_new(STRING_ARRAY.clone(), partition_columns)?;
    let schema_changes: Vec<_> = summary
        .schema_changes()
        .iter()
        .map(schema_change_scalar)
        .collect::<KernelResult<_>>()?;
    let schema_changes = ArrayData::try_new(SCHEMA_CHANGE_ARRAY.clone(), schema_changes)?;
    Ok(vec![
        version.into(),
        summary.timestamp().into(),
        partition_columns.into(),
        summary.partition_columns_changed().into(),
        summary.is_row_tracking_enabled().into(),
        schema_changes.into(),
        nullable(summary.has_data_change(), &DataType::BOOLEAN),
        nullable(summary.num_added_files(), &DataType::LONG),
        nullable(summary.num_removed_files(), &DataType::LONG),
        nullable(summary.operation().map(str::to_string), &DataType::STRING),
        nullable(string_map(summary.operation_metrics())?, &*STRING_MAP),
    ])
}

fn schema_change_scalar(change: &SchemaChange) -> KernelResult<Scalar> {
    let type_json = |data_type: &DataType| serde_json::to_string(data_type).map_err(json_error);
    // The values that only some kinds of change set.
    let (mut new_name, mut old_type, mut new_type, mut added_nullable) = (None, None, None, None);
    let (kind, column) = match change {
        SchemaChange::AddColumn {
            column,
            nullable: is_nullable,
        } => {
            added_nullable = Some(*is_nullable);
            (FfiSchemaChangeKind::AddColumn, column)
        }
        SchemaChange::DropColumn { column } => (FfiSchemaChangeKind::DropColumn, column),
        SchemaChange::RenameColumn {
            column,
            new_name: name,
        } => {
            new_name = Some(name.clone());
            (FfiSchemaChangeKind::RenameColumn, column)
        }
        SchemaChange::ChangeColumnType {
            column,
            old_type: old,
            new_type: new,
        } => {
            old_type = Some(type_json(old)?);
            new_type = Some(type_json(new)?);
            (FfiSchemaChangeKind::ChangeColumnType, column)
        }
        SchemaChange::SetNullable { column } => (FfiSchemaChangeKind::SetNullable, column),
        SchemaChange::SetNotNull { column } => (FfiSchemaChangeKind::SetNotNull, column),
        other => {
            return Err(KernelError::internal_error(format!(
                "Schema change {other:?} has no FFI representation"
            )));
        }
    };
    let column = ArrayData::try_new(STRING_ARRAY.clone(), column.path().iter().cloned())?;
    let values = vec![
        (kind as i32).into(),
        column.into(),
        nullable(new_name, &DataType::STRING),
        nullable(old_type, &DataType::STRING),
        nullable(new_type, &DataType::STRING),
        nullable(added_nullable, &DataType::BOOLEAN),
    ];
    Ok(StructData::try_new(SCHEMA_CHANGE_SCHEMA.clone(), values)?.into())
}

fn string_map(map: Option<&HashMap<String, String>>) -> KernelResult<Option<MapData>> {
    map.map(|map| {
        let entries = map.iter().map(|(key, value)| (key.clone(), value.clone()));
        MapData::try_new(STRING_MAP.clone(), entries)
    })
    .transpose()
}

/// `value` as a scalar, or a null of `data_type`, which is copied only for a null.
fn nullable<T>(value: Option<impl Into<Scalar>>, data_type: &T) -> Scalar
where
    T: Clone + Into<DataType>,
{
    value.map_or_else(|| Scalar::Null(data_type.clone().into()), Into::into)
}

fn json_error(error: serde_json::Error) -> KernelError {
    KernelError::generic(format!("Cannot serialize commit summary: {error}"))
}

#[cfg(test)]
mod tests {
    use delta_kernel::Snapshot;
    use delta_kernel::arrow::array::{Array, AsArray, RecordBatch};
    use delta_kernel::arrow::datatypes::{Int32Type, Int64Type};
    use delta_kernel::engine::arrow_data::EngineDataArrowExt as _;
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
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains,
        assert_extern_result_error_with_message, ok_or_panic,
    };
    use crate::{engine_to_handle, free_engine, free_snapshot, kernel_string_slice};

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

    /// The snapshot of the test table at `version`.
    fn snapshot_at(engine: &Handle<SharedExternEngine>, version: u64) -> Handle<SharedSnapshot> {
        let engine = unsafe { engine.as_ref() }.engine();
        let snapshot = Snapshot::builder_for(TABLE_ROOT)
            .at_version(version)
            .build(engine.as_ref())
            .unwrap();
        snapshot.into()
    }

    /// The summary plan of `range`, whose commits apply to the table at `version_before_start`.
    fn plan_of(
        range: &Handle<SharedCommitRange>,
        engine: &Handle<SharedExternEngine>,
        version_before_start: u64,
    ) -> Handle<SharedCommitSummaryPlan> {
        let snapshot = snapshot_at(engine, version_before_start);
        unsafe {
            let plan = ok_or_panic(commit_range_get_commit_summary_plan(
                range.shallow_copy(),
                engine.shallow_copy(),
                snapshot.shallow_copy(),
            ));
            free_snapshot(snapshot);
            plan
        }
    }

    /// Executes the plan of `plan` on `engine` and returns its batches as engine data handles.
    fn execute(
        plan: &Handle<SharedCommitSummaryPlan>,
        engine: &Handle<SharedExternEngine>,
    ) -> Vec<Handle<ExclusiveEngineData>> {
        let operation = Operation::QueryPlan(unsafe { plan.as_ref() }.plan().clone());
        let engine = unsafe { engine.as_ref() }.engine();
        let batches = engine
            .require_plan_executor()
            .unwrap()
            .execute_op(operation)
            .unwrap()
            .into_data()
            .unwrap();
        batches.map(|batch| batch.unwrap().into()).collect()
    }

    /// Validates `batches` as the result of `plan`, which this consumes.
    fn validate(
        plan: Handle<SharedCommitSummaryPlan>,
        engine: &Handle<SharedExternEngine>,
        mut batches: Vec<Handle<ExclusiveEngineData>>,
    ) -> ExternResult<Handle<ExclusiveEngineData>> {
        unsafe {
            commit_summary_plan_validate_and_get_commit_summaries(
                plan,
                engine.shallow_copy(),
                batches.as_mut_ptr(),
                batches.len(),
            )
        }
        // Dropping `batches` drops only the array: validation consumed the handles.
    }

    fn into_batch(data: Handle<ExclusiveEngineData>) -> RecordBatch {
        unsafe { data.into_inner() }
            .try_into_record_batch()
            .unwrap()
    }

    #[tokio::test]
    async fn validate_returns_one_summary_row_per_commit() {
        let (engine, range) = setup(&[CREATE, ADD_COLUMN, WRITE], 1).await;
        let plan = plan_of(&range, &engine, 0);

        let batches = execute(&plan, &engine);
        let summaries = into_batch(ok_or_panic(validate(plan, &engine, batches)));

        // The table's partition columns and schema changes are known for every commit.
        let schema = summaries.schema();
        for name in [
            "partitionColumns",
            "partitionColumnsChanged",
            "rowTrackingEnabled",
            "schemaChanges",
        ] {
            assert!(!schema.field_with_name(name).unwrap().is_nullable());
        }
        let column = |name: &str| summaries.column_by_name(name).unwrap().clone();
        assert_eq!(
            column("version").as_primitive::<Int64Type>().values(),
            &[1, 2]
        );
        assert_eq!(
            column("numAddedFiles").as_primitive::<Int64Type>().values(),
            &[0, 1]
        );
        let has_data_change = Vec::from_iter(column("hasDataChange").as_boolean().iter());
        assert_eq!(has_data_change, [Some(false), Some(true)]);
        // The table of this test has neither partition columns nor row tracking.
        for name in ["partitionColumnsChanged", "rowTrackingEnabled"] {
            let values = Vec::from_iter(column(name).as_boolean().iter());
            assert_eq!(values, [Some(false), Some(false)], "{name}");
        }
        let operation = column("operation");
        let operation = Vec::from_iter(operation.as_string::<i32>().iter());
        assert_eq!(operation, [None, Some("WRITE")]);

        // The first commit of the range adds a column, which the snapshot before the range
        // tells. The second changes nothing.
        let changes = column("schemaChanges");
        let changes = changes.as_list::<i32>();
        let added = changes.value(0);
        let added = added.as_struct();
        assert_eq!(
            added
                .column_by_name("kind")
                .unwrap()
                .as_primitive::<Int32Type>()
                .value(0),
            FfiSchemaChangeKind::AddColumn as i32
        );
        let added_column = added.column_by_name("column").unwrap();
        let added_column = added_column.as_list::<i32>().value(0);
        assert_eq!(added_column.as_string::<i32>().value(0), "value");
        assert!(
            added
                .column_by_name("nullable")
                .unwrap()
                .as_boolean()
                .value(0)
        );
        assert_eq!(changes.value(1).len(), 0);

        // The metrics map holds what the commits recorded.
        let metrics = column("operationMetrics");
        assert!(metrics.is_null(0));
        assert_eq!(metrics.as_map().value(1).len(), 1);

        unsafe {
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn get_plan_returns_the_encoded_plan() {
        let (engine, range) = setup(&[CREATE, WRITE], 1).await;
        let plan = plan_of(&range, &engine, 0);

        let bytes = unsafe { commit_summary_plan_get_plan(plan.shallow_copy()).into_vec() };

        let operation = Operation::QueryPlan(unsafe { plan.as_ref() }.plan().clone());
        assert_eq!(bytes, operation.to_proto_bytes());

        unsafe {
            free_commit_summary_plan(plan);
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn plan_from_version_zero_reports_the_columns_that_the_first_commit_creates() {
        let (engine, range) = setup(&[CREATE, ADD_COLUMN], 0).await;
        let snapshot = snapshot_at(&engine, 0);

        // No version precedes version 0, so the snapshot at version 0 cannot be the one before
        // the range.
        let before_start = unsafe {
            commit_range_get_commit_summary_plan(
                range.shallow_copy(),
                engine.shallow_copy(),
                snapshot.shallow_copy(),
            )
        };
        assert_extern_result_error_contains(
            before_start,
            FFIKernelError::CommitRangeError,
            "a commit range that starts at version 0 has no version before it",
        );

        let plan = unsafe {
            ok_or_panic(commit_range_get_commit_summary_plan_from_version_zero(
                range.shallow_copy(),
                engine.shallow_copy(),
            ))
        };
        let batches = execute(&plan, &engine);
        let summaries = into_batch(ok_or_panic(validate(plan, &engine, batches)));

        // The first commit adds the column that it creates the table with, and the second
        // commit adds one more.
        assert_eq!(summaries.num_rows(), 2);
        let changes = summaries.column_by_name("schemaChanges").unwrap();
        let changes = changes.as_list::<i32>();
        assert_eq!(changes.value(0).len(), 1);
        assert_eq!(changes.value(1).len(), 1);

        unsafe {
            free_snapshot(snapshot);
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn plan_for_a_later_start_version_needs_the_snapshot_before_it() {
        let (engine, range) = setup(&[CREATE, WRITE], 1).await;

        let without_state = unsafe {
            commit_range_get_commit_summary_plan_from_version_zero(
                range.shallow_copy(),
                engine.shallow_copy(),
            )
        };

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

    #[tokio::test]
    async fn validate_reports_missing_and_duplicate_rows_and_a_null_result() {
        let (engine, range) = setup(&[CREATE, WRITE], 1).await;
        let new_plan = || plan_of(&range, &engine, 0);

        // A null result of length zero is a result without rows.
        let no_rows = unsafe {
            commit_summary_plan_validate_and_get_commit_summaries(
                new_plan(),
                engine.shallow_copy(),
                std::ptr::null_mut(),
                0,
            )
        };
        assert_extern_result_error_with_message(
            no_rows,
            FFIKernelError::CommitRangeError,
            Some("Commit range error: Commit summary result has no row for version 1"),
        );

        let plan = new_plan();
        let mut batches = execute(&plan, &engine);
        batches.extend(execute(&plan, &engine));
        assert_extern_result_error_contains(
            validate(plan, &engine, batches),
            FFIKernelError::CommitRangeError,
            "more than one row for version 1",
        );

        let null_result = unsafe {
            commit_summary_plan_validate_and_get_commit_summaries(
                new_plan(),
                engine.shallow_copy(),
                std::ptr::null_mut(),
                1,
            )
        };
        assert_extern_result_error_contains(
            null_result,
            FFIKernelError::GenericError,
            "plan_result is null but plan_result_len is 1",
        );

        unsafe {
            free_commit_range(range);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::on_success(true)]
    #[case::on_error(false)]
    #[tokio::test]
    async fn validate_consumes_its_plan(#[case] valid_result: bool) {
        let (engine, range) = setup(&[CREATE, WRITE], 1).await;
        let plan = plan_of(&range, &engine, 0);
        // A second reference to the plan, to observe whether the handle's reference is released.
        let observer = unsafe { plan.clone_as_arc() };
        assert_eq!(Arc::strong_count(&observer), 2);
        let batches = if valid_result {
            execute(&plan, &engine)
        } else {
            Vec::new()
        };

        let result = validate(plan, &engine, batches);

        assert_eq!(Arc::strong_count(&observer), 1);
        if valid_result {
            assert_eq!(into_batch(ok_or_panic(result)).num_rows(), 1);
        } else {
            // This also releases the error, which the test's error allocator owns until then.
            assert_extern_result_error_contains(
                result,
                FFIKernelError::CommitRangeError,
                "no row for version 1",
            );
        }

        unsafe {
            free_commit_range(range);
            free_engine(engine);
        }
    }

    /// The value of the field `name` of the schema change row `change`.
    fn field<'a>(change: &'a StructData, name: &str) -> &'a Scalar {
        let index = change.fields().position(|field| field.name() == name);
        &change.values()[index.unwrap()]
    }

    /// What the row of `change` holds: its kind, its column path, its `newName`, `oldDataType`
    /// and `newDataType`, and its `nullable`.
    fn encoded(change: &SchemaChange) -> (i32, Vec<String>, [Option<String>; 3], Option<bool>) {
        let Scalar::Struct(row) = schema_change_scalar(change).unwrap() else {
            panic!("a schema change is a struct");
        };
        let Scalar::Integer(kind) = field(&row, "kind") else {
            panic!("a kind is an integer");
        };
        let Scalar::Array(column) = field(&row, "column") else {
            panic!("a column path is an array");
        };
        let text = |value: &Scalar| match value {
            Scalar::String(text) => Some(text.clone()),
            Scalar::Null(_) => None,
            other => panic!("expected a string or null, got {other:?}"),
        };
        let column = column
            .array_elements()
            .iter()
            .map(|segment| text(segment).unwrap());
        let nullable = match field(&row, "nullable") {
            Scalar::Boolean(nullable) => Some(*nullable),
            Scalar::Null(_) => None,
            other => panic!("expected a boolean or null, got {other:?}"),
        };
        let texts = ["newName", "oldDataType", "newDataType"];
        (
            *kind,
            column.collect(),
            texts.map(|name| text(field(&row, name))),
            nullable,
        )
    }

    #[test]
    fn every_kind_of_schema_change_has_its_own_kind_value_and_columns() {
        let column = || ColumnName::new(["list", "element"]);
        let path = || vec!["list".to_string(), "element".to_string()];
        let some = |text: &str| Some(text.to_string());
        let no_text = || [None, None, None];

        // The kind values are part of the C interface, so they are spelled out here.
        for nullable in [true, false] {
            let add = SchemaChange::AddColumn {
                column: column(),
                nullable,
            };
            assert_eq!(encoded(&add), (0, path(), no_text(), Some(nullable)));
        }

        let drop = SchemaChange::DropColumn { column: column() };
        assert_eq!(encoded(&drop), (1, path(), no_text(), None));

        let rename = SchemaChange::RenameColumn {
            column: column(),
            new_name: "c".to_string(),
        };
        assert_eq!(encoded(&rename), (2, path(), [some("c"), None, None], None));

        let change_type = SchemaChange::ChangeColumnType {
            column: column(),
            old_type: DataType::INTEGER,
            new_type: DataType::LONG,
        };
        let types = [None, some("\"integer\""), some("\"long\"")];
        assert_eq!(encoded(&change_type), (3, path(), types, None));

        let set_nullable = SchemaChange::SetNullable { column: column() };
        assert_eq!(encoded(&set_nullable), (4, path(), no_text(), None));
        let set_not_null = SchemaChange::SetNotNull { column: column() };
        assert_eq!(encoded(&set_not_null), (5, path(), no_text(), None));
    }
}
