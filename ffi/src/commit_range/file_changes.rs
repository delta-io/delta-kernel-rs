//! The file changes of a commit range: a declarative plan that lists the files the given commits
//! of the range added and removed.
//!
//! ```text
//! commit_range_visit_commit_summaries(range, engine, state, context, visitor)
//!   // or commit_range_visit_commit_summaries_from_version_zero(range, engine, context, visitor)
//!   // validates the range; collect the versions of every commit whose summary does not
//!   // report has_data_change == Some(false)
//! commit_range_file_changes_plan_for_versions(range, engine, versions)
//!   // -> OptionalValue<KernelOwnedBytes>: a proto `Operation`, or None
//! free_kernel_bytes(bytes)
//! ```
//!
//! [`CommitRange::file_changes_plan`] documents who runs the plan, its rows and the preconditions
//! that the plan relies on.
//!
//! [`CommitRange::file_changes_plan`]: delta_kernel::commit_range::CommitRange::file_changes_plan

use super::SharedCommitRange;
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::plans::query_plan_bytes;
use crate::{
    ExternResult, FfiSlice, IntoExternResult, KernelOwnedBytes, OptionalValue, SharedExternEngine,
};

/// Builds the plan that lists the files the commits of `versions` in `commit_range` added and
/// removed, and returns it as proto-serialized [`Operation`](delta_kernel::Operation) bytes.
///
/// `versions` may be in any order. Pass the versions of every commit of the range whose summary
/// does not report `has_data_change` as `Some(false)`. An empty slice, whether its pointer is null
/// or not, reads no commit.
///
/// On success, returns an [`OptionalValue`]:
/// - [`OptionalValue::Some`] wraps a [`KernelOwnedBytes`] buffer holding the proto-serialized
///   `delta.kernel.operation.Operation` message (a `QueryPlan`). The engine owns the buffer and
///   must free it with [`free_kernel_bytes`](crate::free_kernel_bytes).
/// - [`OptionalValue::None`]: no commit to read, because `versions` is empty.
///
/// The plan's rows have the schema of [`FileChange`](delta_kernel::commit_range::FileChange). See
/// [`CommitRange::file_changes_plan`](delta_kernel::commit_range::CommitRange::file_changes_plan)
/// for who runs the plan, what the rows mean and the plan's preconditions. `engine` is used only
/// to allocate errors.
///
/// Returns a `CommitRangeError` for an invalid range or version list, or a `GenericError` if
/// `versions` has a null pointer and a nonzero length; other errors propagate from building the
/// plan.
///
/// # Safety
///
/// Caller is responsible for passing valid handles, which are borrowed for this call. A non-empty
/// `versions` must address that many aligned, initialized `u64` values readable for this call.
/// Kernel retains no input memory after the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn commit_range_file_changes_plan_for_versions(
    commit_range: Handle<SharedCommitRange>,
    engine: Handle<SharedExternEngine>,
    versions: FfiSlice<u64>,
) -> ExternResult<OptionalValue<KernelOwnedBytes>> {
    let engine = unsafe { engine.as_ref() };
    let result: delta_kernel::Result<_> = catch_panic(|| {
        let commit_range = unsafe { commit_range.as_ref() };
        // SAFETY: a non-empty slice is aligned, initialized, and readable for this call.
        let versions = unsafe { versions.try_as_slice() }?;
        Ok(query_plan_bytes(commit_range.file_changes_plan(versions)?))
    });
    unsafe { result.into_extern_result(&engine) }
}

#[cfg(test)]
mod tests {
    use delta_kernel::commit_range::FileChange;
    use delta_kernel::plans::proto::operation as proto_op;
    use delta_kernel::plans::proto::plan::operator::Op;
    use delta_kernel::plans::proto::plan::{Plan, PlanNode};
    use delta_kernel::schema::{StructType, ToSchema as _};
    use prost::Message as _;
    use rstest::rstest;

    use super::*;
    use crate::commit_range::free_commit_range;
    use crate::commit_range::tests::in_memory_table::{CREATE, WRITE, setup};
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{assert_extern_result_error_contains, ok_or_panic};
    use crate::free_engine;

    const WRITE_B: &str = concat!(
        r#"{"add":{"path":"b","partitionValues":{},"#,
        r#""size":1,"modificationTime":1,"dataChange":true}}"#,
    );
    const COMMITS: [&str; 3] = [CREATE, WRITE, WRITE_B];

    fn file_changes_plan(
        range: &Handle<SharedCommitRange>,
        engine: &Handle<SharedExternEngine>,
        versions: FfiSlice<u64>,
    ) -> ExternResult<OptionalValue<KernelOwnedBytes>> {
        unsafe {
            commit_range_file_changes_plan_for_versions(
                range.shallow_copy(),
                engine.shallow_copy(),
                versions,
            )
        }
    }

    fn decode_plan(bytes: OptionalValue<KernelOwnedBytes>) -> Plan {
        let OptionalValue::Some(bytes) = bytes else {
            panic!("expected a plan for a non-empty version list");
        };
        let bytes = unsafe { bytes.into_vec() };
        let op = proto_op::Operation::decode(bytes.as_slice()).unwrap();
        let Some(proto_op::operation::Op::QueryPlan(plan)) = op.op else {
            panic!("expected a QueryPlan operation");
        };
        plan
    }

    fn op_of(node: &PlanNode) -> Option<&Op> {
        node.op.as_ref().and_then(|op| op.op.as_ref())
    }

    #[rstest]
    #[case::every_commit(&[0, 1, 2], 3)]
    #[case::subset(&[2], 1)]
    #[tokio::test]
    async fn returns_a_query_plan_with_the_file_change_schema(
        #[case] versions: &[u64],
        #[case] expected_num_files: usize,
    ) {
        let (engine, range) = setup(&COMMITS, 0).await;

        let result = file_changes_plan(&range, &engine, unsafe { FfiSlice::new_unsafe(versions) });
        let plan = decode_plan(ok_or_panic(result));

        let num_files: usize = plan
            .nodes
            .iter()
            .filter_map(|node| match op_of(node) {
                Some(Op::ScanJson(scan)) => Some(scan.files.len()),
                _ => None,
            })
            .sum();
        assert_eq!(num_files, expected_num_files);
        let Some(Op::Project(project)) = plan.nodes.last().and_then(op_of) else {
            panic!("expected the terminal node to project to the output schema");
        };
        let schema = StructType::try_from(project.schema.clone().unwrap()).unwrap();
        assert_eq!(&schema, FileChange::schema_ref().as_ref());

        unsafe { free_commit_range(range) };
        unsafe { free_engine(engine) };
    }

    #[rstest]
    #[case::empty_slice(std::ptr::NonNull::<u64>::dangling().as_ptr().cast_const())]
    #[case::empty_slice_with_null_pointer(std::ptr::null())]
    #[tokio::test]
    async fn empty_version_list_returns_no_plan(#[case] ptr: *const u64) {
        let (engine, range) = setup(&COMMITS, 0).await;

        let result = file_changes_plan(&range, &engine, FfiSlice { ptr, len: 0 });

        assert!(matches!(ok_or_panic(result), OptionalValue::None));
        unsafe { free_commit_range(range) };
        unsafe { free_engine(engine) };
    }

    #[rstest]
    #[case::outside_the_range(
        unsafe { FfiSlice::new_unsafe(&[1, 3]) },
        FFIKernelError::CommitRangeError,
        "is not a commit of the range"
    )]
    #[case::repeated(
        unsafe { FfiSlice::new_unsafe(&[1, 1]) },
        FFIKernelError::CommitRangeError,
        "listed more than once"
    )]
    #[case::null_pointer_with_a_length(
        FfiSlice { ptr: std::ptr::null(), len: 1 },
        FFIKernelError::GenericError,
        "slice pointer is null"
    )]
    #[tokio::test]
    async fn invalid_version_list_is_an_error(
        #[case] versions: FfiSlice<u64>,
        #[case] error: FFIKernelError,
        #[case] token: &str,
    ) {
        let (engine, range) = setup(&COMMITS, 0).await;

        let result = file_changes_plan(&range, &engine, versions);

        assert_extern_result_error_contains(result, error, token);
        unsafe { free_commit_range(range) };
        unsafe { free_engine(engine) };
    }
}
