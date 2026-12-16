//! File name generation through the C API.

use std::sync::Arc;

use delta_kernel::plans::FileNamer;
use delta_kernel::plans::proto::plan as proto_plan;
use delta_kernel::{KernelError, KernelResult};
use delta_kernel_ffi_macros::handle_descriptor;
use prost::Message as _;

use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::{ErrorAllocators, KernelBytesSlice, KernelOwnedBytes};

/// Shared file naming configuration; release owned handles with [`free_file_namer`].
#[handle_descriptor(target=FileNamer, mutable=false, sized=true)]
pub struct SharedFileNamer;

/// Decodes protobuf [`proto_plan::FileNamer`] configuration into an owned handle.
///
/// # Safety
/// Non-null `serialized_config.ptr` must cover `serialized_config.len` initialized bytes for
/// this call. Non-null `error_allocators` must point to valid [`ErrorAllocators`] for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn file_namer_from_bytes(
    serialized_config: KernelBytesSlice,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<Handle<SharedFileNamer>> {
    let Some(error_allocators) = (unsafe { error_allocators.as_ref() }) else {
        return ExternResult::Err(std::ptr::null_mut());
    };
    let result = catch_panic(|| -> KernelResult<Handle<SharedFileNamer>> {
        let config = proto_plan::FileNamer::decode(unsafe { serialized_config.try_as_slice() }?)
            .map_err(KernelError::generic_err)?;
        Ok(Arc::new(FileNamer::try_from(config)?).into())
    });
    unsafe { result.into_extern_result(error_allocators) }
}

/// Generates a fresh name as owned UTF-8 bytes.
///
/// # Safety
/// `namer` must remain a valid [`Handle`] for this call. Non-null `error_allocators` must
/// point to valid [`ErrorAllocators`] for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn file_namer_next_path(
    namer: Handle<SharedFileNamer>,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<KernelOwnedBytes> {
    let Some(error_allocators) = (unsafe { error_allocators.as_ref() }) else {
        return ExternResult::Err(std::ptr::null_mut());
    };
    let result = catch_panic(|| -> KernelResult<KernelOwnedBytes> {
        Ok(unsafe { namer.as_ref() }.next_path()?.into_bytes().into())
    });
    unsafe { result.into_extern_result(error_allocators) }
}

/// Consumes and releases a file namer.
///
/// # Safety
/// `namer` must be a valid, unborrowed [`Handle`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_file_namer(namer: Handle<SharedFileNamer>) {
    unsafe { namer.drop_handle() }
}

#[cfg(test)]
mod tests {
    use std::ptr;

    use delta_kernel::plans::FileNamer;
    use delta_kernel::plans::proto::plan as proto_plan;
    use prost::Message as _;
    use rstest::rstest;

    use super::{file_namer_from_bytes, file_namer_next_path, free_file_namer};
    use crate::error::{ExternResult, FFIKernelError};
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains, ok_or_panic,
    };
    use crate::{KernelBytesSlice, free_kernel_bytes, kernel_bytes_slice};

    #[rstest]
    #[case::no_prefix(None)]
    #[case::prefix(Some("part-"))]
    fn file_namer_ffi_paths_outlive_configuration_and_handle(#[case] prefix: Option<&str>) {
        // GIVEN: a handle decoded once from transportable naming configuration.
        let config = proto_plan::FileNamer::from(&FileNamer::UuidParquet {
            prefix: prefix.map(str::to_owned),
        })
        .encode_to_vec();
        let namer = ok_or_panic(unsafe {
            file_namer_from_bytes(kernel_bytes_slice!(config), &TEST_ERROR_ALLOCATORS)
        });
        drop(config);

        // WHEN: repeated calls borrow the same handle, which is then released.
        let [first, second, third] = [(); 3].map(|_| {
            ok_or_panic(unsafe {
                file_namer_next_path(namer.shallow_copy(), &TEST_ERROR_ALLOCATORS)
            })
        });
        unsafe { free_file_namer(namer) };

        // THEN: independent result buffers retain fresh names after their sources are released.
        let first = unsafe { first.into_vec() };
        let second = unsafe { second.into_vec() };
        assert_ne!(first, second);
        let path = std::str::from_utf8(&first).unwrap();
        assert!(path.starts_with(prefix.unwrap_or_default()));
        assert!(!path.contains('/'));
        assert!(path.ends_with(".parquet"));
        unsafe { free_kernel_bytes(third) };
    }

    #[test]
    fn file_namer_ffi_null_allocator_returns_null_error() {
        let result = unsafe {
            file_namer_from_bytes(
                KernelBytesSlice {
                    ptr: ptr::null(),
                    len: 1,
                },
                ptr::null(),
            )
        };
        assert!(matches!(result, ExternResult::Err(error) if error.is_null()));
    }

    #[test]
    fn file_namer_ffi_next_path_null_allocator_returns_null_error() {
        let config =
            proto_plan::FileNamer::from(&FileNamer::UuidParquet { prefix: None }).encode_to_vec();
        let namer = ok_or_panic(unsafe {
            file_namer_from_bytes(kernel_bytes_slice!(config), &TEST_ERROR_ALLOCATORS)
        });
        let result = unsafe { file_namer_next_path(namer.shallow_copy(), ptr::null()) };
        assert!(matches!(result, ExternResult::Err(error) if error.is_null()));
        unsafe { free_file_namer(namer) };
    }

    #[rstest]
    #[case::malformed(
        KernelBytesSlice { ptr: b"\xff".as_ptr(), len: 1 },
        "invalid varint",
    )]
    #[case::unknown_strategy(
        KernelBytesSlice { ptr: [0x12, 0x00].as_ptr(), len: 2 },
        "FileNamer proto missing strategy",
    )]
    #[case::json_config(
        KernelBytesSlice { ptr: b"\"UuidParquet\"".as_ptr(), len: 13 },
        "buffer underflow",
    )]
    #[case::truncated_config(
        KernelBytesSlice { ptr: b"\x0a\x01".as_ptr(), len: 2 },
        "buffer underflow",
    )]
    #[case::wrong_strategy_wire_type(
        KernelBytesSlice { ptr: [0x08, 0x00].as_ptr(), len: 2 },
        "invalid wire type",
    )]
    #[case::null_empty(
        KernelBytesSlice { ptr: ptr::null(), len: 0 },
        "FileNamer proto missing strategy",
    )]
    #[case::null_nonempty(
        KernelBytesSlice { ptr: ptr::null(), len: 1 },
        "byte pointer is null with length 1",
    )]
    fn file_namer_ffi_invalid_config_returns_allocated_error(
        #[case] config: KernelBytesSlice,
        #[case] message: &str,
    ) {
        let result = unsafe { file_namer_from_bytes(config, &TEST_ERROR_ALLOCATORS) };
        assert_extern_result_error_contains(result, FFIKernelError::GenericError, message);
    }
}
