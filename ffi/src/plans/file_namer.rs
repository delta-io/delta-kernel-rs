//! Filename generation from transportable kernel-owned configuration.

use delta_kernel::plans::FileNamer;
use delta_kernel::plans::proto::expressions as proto_expr;
use delta_kernel::{KernelError, KernelResult};
use prost::Message;

use crate::error::{ExternResult, IntoExternResult};
use crate::panic::catch_panic;
use crate::{ErrorAllocators, KernelBytesSlice, KernelOwnedBytes};

/// Generates a fresh file name from opaque serialized [`FileNamer`] configuration.
///
/// `partition_values` is a protobuf `expressions.StructData`; an empty struct is encoded as empty
/// bytes. Fields must be uniquely named, have primitive types, and match their values' types and
/// nullability. UUID configuration uses only its static prefix and suffix, ignoring partitions.
///
/// Returns owned UTF-8 bytes. Release them exactly once with
/// [`free_kernel_bytes`](crate::free_kernel_bytes). Configuration and partition inputs are borrowed
/// only for this call. This helper validates configuration and typed partitions; the consumer must
/// validate the generated relative URI path and destination containment before writing a file.
///
/// # Safety
/// Non-null input pointers must address initialized bytes for their lengths. NULL with zero length
/// represents empty bytes; NULL with nonzero length returns an error. If non-null,
/// `error_allocators` must be aligned and initialized, with callbacks and
/// context valid for this call and safe for concurrent use if shared. A NULL allocator returns
/// `ExternResult::Err(NULL)` without reading either input.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn evaluate_file_namer(
    serialized_config: KernelBytesSlice,
    partition_values: KernelBytesSlice,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<KernelOwnedBytes> {
    let Some(error_allocators) = (unsafe { error_allocators.as_ref() }) else {
        return ExternResult::Err(std::ptr::null_mut());
    };
    let result = catch_panic(|| -> KernelResult<KernelOwnedBytes> {
        let config = FileNamer::from_bytes(unsafe { serialized_config.try_as_slice() }?)?;
        let partitions =
            proto_expr::StructData::decode(unsafe { partition_values.try_as_slice() }?)
                .map_err(KernelError::generic_err)?
                .try_into_primitive_map()?;
        Ok(config.next_path(&partitions)?.into_bytes().into())
    });
    unsafe { result.into_extern_result(error_allocators) }
}

#[cfg(test)]
mod tests {
    use std::ptr;

    use delta_kernel::expressions::Scalar;
    use delta_kernel::plans::FileNamer;
    use delta_kernel::plans::proto::expressions as proto_expr;
    use delta_kernel::schema::{DataType, StructField};
    use prost::Message;
    use rstest::rstest;

    use super::evaluate_file_namer;
    use crate::error::ExternResult;
    use crate::ffi_test_utils::{TEST_ERROR_ALLOCATORS, recover_error};
    use crate::{KernelBytesSlice, free_kernel_bytes, kernel_bytes_slice};

    #[test]
    fn file_namer_ffi_returns_owned_paths() {
        // GIVEN: serialized configuration with no live native owner.
        let config = FileNamer::uuid("region=New%20York/part-", ".parquet").to_bytes();
        let partitions = proto_expr::StructData::default().encode_to_vec();
        let evaluate = || unsafe {
            evaluate_file_namer(
                kernel_bytes_slice!(config),
                kernel_bytes_slice!(partitions),
                &TEST_ERROR_ALLOCATORS,
            )
        };

        // WHEN: the same bytes are evaluated twice.
        let ExternResult::Ok(first) = evaluate() else {
            panic!("first naming failed")
        };
        let ExternResult::Ok(second) = evaluate() else {
            panic!("second naming failed")
        };
        drop(config);
        drop(partitions);

        // THEN: result buffers remain valid after releasing all inputs.
        let first = unsafe { first.into_vec() };
        let first = std::str::from_utf8(&first).unwrap();
        assert!(first.starts_with("region=New%20York/part-"));
        assert!(first.ends_with(".parquet"));
        unsafe { free_kernel_bytes(second) };
    }

    #[test]
    fn file_namer_ffi_null_allocator_returns_null_error() {
        let result = unsafe {
            evaluate_file_namer(
                KernelBytesSlice {
                    ptr: ptr::null(),
                    len: 1,
                },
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
    fn file_namer_ffi_invalid_config_returns_allocated_error() {
        let malformed_bytes = [0xff];
        let empty_bytes: [u8; 0] = [];
        let result = unsafe {
            evaluate_file_namer(
                kernel_bytes_slice!(malformed_bytes),
                kernel_bytes_slice!(empty_bytes),
                &TEST_ERROR_ALLOCATORS,
            )
        };
        let ExternResult::Err(error) = result else {
            panic!("invalid config accepted")
        };
        assert!(!unsafe { recover_error(error) }.message.is_empty());
    }

    #[rstest]
    #[case::config_pointer(true, false)]
    #[case::partitions_pointer(false, false)]
    #[case::malformed_partitions(false, true)]
    fn file_namer_ffi_rejects_invalid_bytes(#[case] config_pointer: bool, #[case] malformed: bool) {
        // GIVEN: invalid pointers or malformed bytes for one borrowed input.
        let config = FileNamer::uuid("part-", ".parquet").to_bytes();
        let malformed_bytes = [0xff];
        let empty_bytes: [u8; 0] = [];
        let bad_slice = KernelBytesSlice {
            ptr: ptr::null(),
            len: 1,
        };
        let (config, partitions) = if config_pointer {
            (bad_slice, kernel_bytes_slice!(empty_bytes))
        } else if malformed {
            (
                kernel_bytes_slice!(config),
                kernel_bytes_slice!(malformed_bytes),
            )
        } else {
            (kernel_bytes_slice!(config), bad_slice)
        };
        // WHEN: the helper validates both inputs before generating a name.
        let result = unsafe { evaluate_file_namer(config, partitions, &TEST_ERROR_ALLOCATORS) };
        // THEN: validation returns an allocated error that the caller can recover.
        let ExternResult::Err(error) = result else {
            panic!("invalid bytes accepted")
        };
        assert!(!unsafe { recover_error(error) }.message.is_empty());
    }

    #[rstest]
    #[case::valid(Scalar::Integer(7), true)]
    #[case::wrong_type(Scalar::String("7".into()), false)]
    #[case::required_null(Scalar::Null(DataType::INTEGER), false)]
    fn file_namer_ffi_validates_typed_partitions(#[case] value: Scalar, #[case] valid: bool) {
        // GIVEN: a required integer field with a matching or invalid scalar payload.
        let config = FileNamer::uuid("part-", ".parquet").to_bytes();
        let partitions = proto_expr::StructData {
            fields: vec![(&StructField::not_null("p", DataType::INTEGER)).into()],
            values: vec![(&value).into()],
        }
        .encode_to_vec();
        // WHEN: the helper decodes the typed record and generates a path.
        let result = unsafe {
            evaluate_file_namer(
                kernel_bytes_slice!(config),
                kernel_bytes_slice!(partitions),
                &TEST_ERROR_ALLOCATORS,
            )
        };
        // THEN: valid input yields owned bytes; invalid input yields a recoverable error.
        match result {
            ExternResult::Ok(bytes) => {
                unsafe { free_kernel_bytes(bytes) };
                assert!(valid, "invalid partition accepted");
            }
            ExternResult::Err(error) => {
                let error = unsafe { recover_error(error) };
                assert!(!valid, "valid partition rejected: {}", error.message);
            }
        }
    }
}
