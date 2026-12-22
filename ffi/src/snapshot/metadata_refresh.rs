//! Plans metadata refreshes from host-retained relations.

use std::sync::Arc;

use delta_kernel::plans::RelationRef;
use delta_kernel::{KernelError, Operation, Result};

use crate::error::IntoExternResult;
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::scan::{EngineSchema, FfiPartitionValuesOptions, FfiStatsOptions};
use crate::schema_visitor::{KernelSchemaVisitorState, extract_kernel_schema};
use crate::{
    ExternResult, KernelOwnedBytes, KernelStringSlice, OptionalValue, SharedExternEngine,
    SharedSnapshot,
};

/// Plans complete live-file metadata from a retained relation and commits after `base_version`.
///
/// The relation schema describes the actual retained rows, with an `add` struct using Delta
/// action names. The caller guarantees complete, reconciled, unfiltered live adds for this table
/// at `base_version`, with compatible path/deletion-vector identities and parsed-value semantics.
/// `stats_options` and `partition_options` describe the current output request. No producing scan
/// is required. See [`delta_kernel::Snapshot::plan_metadata_refresh`] for the schema contract.
///
/// Borrows both handles and every input descriptor. The relation ID and schema are copied into
/// the returned plan; rows remain in the host. `Some` contains an owned, protobuf-serialized
/// `Operation(QueryPlan)` buffer that the caller must release with [`crate::free_kernel_bytes`].
/// `None` requests a full rebuild because the retained information or log interval is unusable.
/// Same-version and typed-empty inputs return a plan. Unresolvable relation IDs fail when that
/// plan executes; they are not a rebuild signal. The host must retain the relation until then.
///
/// # Safety
///
/// `snapshot` and `engine` must be valid handles throughout the call. `relation_schema` and
/// `stats_options` must be aligned, initialized, readable pointers, or NULL (which returns an
/// error). The schema visitor and its context must remain valid and must not unwind across the
/// ABI. All nested schema/options slices and `relation_id` bytes are borrowed for this call and
/// follow [`crate::FfiSlice`]'s pointer/length contract. Enum arguments must have valid tags.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_plan_metadata_refresh(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    base_version: u64,
    relation_id: KernelStringSlice,
    relation_schema: *const EngineSchema,
    stats_options: *const FfiStatsOptions,
    partition_options: FfiPartitionValuesOptions,
) -> ExternResult<OptionalValue<KernelOwnedBytes>> {
    let engine = unsafe { engine.as_ref() };
    let result: Result<_> = catch_panic(|| {
        let schema = unsafe { relation_schema.as_ref() }
            .ok_or_else(|| KernelError::generic("relation_schema must not be NULL"))?;
        let stats = unsafe { stats_options.as_ref() }
            .ok_or_else(|| KernelError::generic("stats_options must not be NULL"))?;
        let mut visitor = KernelSchemaVisitorState::default();
        let schema_id = (schema.visitor)(schema.schema, &mut visitor);
        let schema = Arc::new(extract_kernel_schema(&mut visitor, schema_id)?);
        let relation = RelationRef::new(unsafe { relation_id.try_to_string() }?, schema);
        let stats = unsafe { stats.try_to_kernel() }?;
        let snapshot = unsafe { snapshot.clone_as_arc() };
        let plan = snapshot.plan_metadata_refresh(
            engine.engine().as_ref(),
            base_version,
            relation,
            stats,
            partition_options.into(),
        )?;
        Ok(plan
            .map(|plan| Operation::QueryPlan(plan).to_proto_bytes().into())
            .into())
    });
    unsafe { result.into_extern_result(&engine) }
}

#[cfg(all(test, feature = "default-engine-base"))]
mod tests {
    use std::ffi::c_void;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::ptr;

    use delta_kernel::Snapshot;
    use delta_kernel::engine::sync::SyncEngine;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::plans::proto::{operation as proto_op, plan as proto_plan};
    use prost::Message as _;
    use rstest::rstest;
    use test_utils::{TestAction, actions_to_string, add_commit};

    use super::*;
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains, ok_or_panic,
    };
    use crate::schema_visitor::{
        visit_field_boolean, visit_field_long, visit_field_map, visit_field_string,
        visit_field_struct,
    };
    use crate::{
        engine_to_handle, free_engine, free_kernel_bytes, free_snapshot, kernel_string_slice,
    };

    async fn fixture() -> (Handle<SharedSnapshot>, Handle<SharedExternEngine>) {
        let store = Arc::new(InMemory::new());
        add_commit(
            "memory:///",
            store.as_ref(),
            0,
            actions_to_string(vec![TestAction::Metadata]),
        )
        .await
        .unwrap();
        let engine = Arc::new(SyncEngine::new_with_store(store));
        let snapshot = Snapshot::builder_for("memory:///")
            .build(engine.as_ref())
            .unwrap();
        (
            snapshot.into(),
            engine_to_handle(engine, TEST_ERROR_ALLOCATORS),
        )
    }

    extern "C" fn push_relation_schema(
        _context: *mut c_void,
        state: &mut KernelSchemaVisitorState,
    ) -> usize {
        // Catch fixture failures here so no Rust panic crosses the C callback boundary.
        catch_unwind(AssertUnwindSafe(|| {
            let name = "path";
            let path = ok_or_panic(unsafe {
                visit_field_string(
                    state,
                    kernel_string_slice!(name),
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let name = "size";
            let size = ok_or_panic(unsafe {
                visit_field_long(
                    state,
                    kernel_string_slice!(name),
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let name = "modificationTime";
            let modified = ok_or_panic(unsafe {
                visit_field_long(
                    state,
                    kernel_string_slice!(name),
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let name = "dataChange";
            let changed = ok_or_panic(unsafe {
                visit_field_boolean(
                    state,
                    kernel_string_slice!(name),
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let name = "key";
            let key = ok_or_panic(unsafe {
                visit_field_string(
                    state,
                    kernel_string_slice!(name),
                    false,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let name = "value";
            let value = ok_or_panic(unsafe {
                visit_field_string(
                    state,
                    kernel_string_slice!(name),
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let name = "partitionValues";
            let partitions = ok_or_panic(unsafe {
                visit_field_map(
                    state,
                    kernel_string_slice!(name),
                    key,
                    value,
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let fields = [changed, modified, size, partitions, path];
            let name = "add";
            let add = ok_or_panic(unsafe {
                visit_field_struct(
                    state,
                    kernel_string_slice!(name),
                    fields.as_ptr(),
                    fields.len(),
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            });
            let name = "root";
            ok_or_panic(unsafe {
                visit_field_struct(
                    state,
                    kernel_string_slice!(name),
                    [add].as_ptr(),
                    1,
                    true,
                    ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                )
            })
        }))
        .unwrap_or(0)
    }

    extern "C" fn invalid_schema(
        _context: *mut c_void,
        _state: &mut KernelSchemaVisitorState,
    ) -> usize {
        usize::MAX
    }

    #[rstest]
    #[case::typed_empty_plan(false)]
    #[case::missing_statistics_rebuild(true)]
    #[tokio::test]
    async fn refresh_ffi_returns_operation_bytes_or_rebuild(#[case] request_statistics: bool) {
        // GIVEN: an empty table and a caller-owned relation schema without retained statistics.
        let (snapshot, engine) = fixture().await;
        let schema = EngineSchema {
            schema: ptr::null_mut(),
            visitor: push_relation_schema,
        };
        let stats = if request_statistics {
            FfiStatsOptions::AllStruct
        } else {
            FfiStatsOptions::None
        };

        // WHEN: the host requests metadata refresh without constructing a Scan.
        let relation_id = "retained-empty";
        let result = ok_or_panic(unsafe {
            snapshot_plan_metadata_refresh(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                0,
                kernel_string_slice!(relation_id),
                &schema,
                &stats,
                FfiPartitionValuesOptions::StringMapOnly,
            )
        });

        // THEN: a typed empty input yields an owned QueryPlan, while missing information requests a
        // rebuild.
        match result {
            OptionalValue::None => assert!(request_statistics),
            OptionalValue::Some(bytes) => {
                assert!(!request_statistics);
                let bytes = unsafe { bytes.into_vec() };
                let operation = proto_op::Operation::decode(bytes.as_slice()).unwrap();
                let Some(proto_op::operation::Op::QueryPlan(plan)) = operation.op else {
                    panic!("query plan")
                };
                let sources: Vec<_> = plan
                    .nodes
                    .iter()
                    .filter_map(|node| match node.op.as_ref()?.op.as_ref()? {
                        proto_plan::operator::Op::RelationSource(source) => Some(source),
                        _ => None,
                    })
                    .collect();
                assert_eq!(sources.len(), 1);
                assert_eq!(sources[0].id, "retained-empty");
                assert_eq!(sources[0].schema.as_ref().unwrap().fields[0].name, "add");
            }
        }
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::null_schema("schema", FFIKernelError::GenericError, "relation_schema")]
    #[case::null_options("options", FFIKernelError::GenericError, "stats_options")]
    #[case::invalid_utf8("utf8", FFIKernelError::Utf8Error, "utf-8")]
    #[case::invalid_visitor("visitor", FFIKernelError::SchemaError, "Nonexistent id")]
    #[tokio::test]
    async fn refresh_ffi_rejects_bad_inputs_without_consuming_handles(
        #[case] invalid: &str,
        #[case] code: FFIKernelError,
        #[case] message: &str,
    ) {
        // GIVEN: borrowed handles and one malformed input descriptor.
        let (snapshot, engine) = fixture().await;
        let schema = EngineSchema {
            schema: ptr::null_mut(),
            visitor: if invalid == "visitor" {
                invalid_schema
            } else {
                push_relation_schema
            },
        };
        let stats = FfiStatsOptions::None;
        let bad_utf8 = [0xffu8];
        let relation_id = "retained";
        let id = if invalid == "utf8" {
            KernelStringSlice {
                ptr: bad_utf8.as_ptr().cast(),
                len: bad_utf8.len(),
            }
        } else {
            kernel_string_slice!(relation_id)
        };

        // WHEN: the FFI validates schema/options pointers, UTF-8, and the schema visitor result.
        let result = unsafe {
            snapshot_plan_metadata_refresh(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                0,
                id,
                if invalid == "schema" {
                    ptr::null()
                } else {
                    &schema
                },
                if invalid == "options" {
                    ptr::null()
                } else {
                    &stats
                },
                FfiPartitionValuesOptions::StringMapOnly,
            )
        };
        assert_extern_result_error_contains(result, code, message);

        // THEN: both borrowed handles remain usable, and the returned buffer has the named release
        // path.
        let valid = EngineSchema {
            schema: ptr::null_mut(),
            visitor: push_relation_schema,
        };
        let result = ok_or_panic(unsafe {
            snapshot_plan_metadata_refresh(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                0,
                kernel_string_slice!(relation_id),
                &valid,
                &stats,
                FfiPartitionValuesOptions::StringMapOnly,
            )
        });
        let OptionalValue::Some(bytes) = result else {
            panic!("typed empty plan")
        };
        unsafe {
            free_kernel_bytes(bytes);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }
}
