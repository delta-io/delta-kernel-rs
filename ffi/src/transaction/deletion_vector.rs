//! FFI surface for deletion-vector update transactions.
//!
//! Engines build a descriptor map from connector-authored DVs, then pass it with scan metadata to
//! [`update_table_txn_update_deletion_vectors`] to stage the remove/add action pairs.

use std::collections::HashMap;
use std::os::raw::c_int;

use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::transaction::Transaction;
use delta_kernel::{KernelError, KernelResult, Result};
use delta_kernel_ffi_macros::handle_descriptor;

use super::ExclusiveUpdateTableTransaction;
use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::scan::SharedScanMetadataIterator;
use crate::{KernelStringSlice, SharedExternEngine, TryFromStringSlice};

// =============================================================================
// DvDescriptorMap: opaque map handle
// =============================================================================

/// Owns a map from data-file path to the new [`DeletionVectorDescriptor`] for that file.
/// Engines build the map by inserting descriptors and pass it to
/// [`update_table_txn_update_deletion_vectors`].
pub struct DvDescriptorMap {
    inner: HashMap<String, DeletionVectorDescriptor>,
}

/// Mutable handle for a deletion vector descriptor map.
#[handle_descriptor(target=DvDescriptorMap, mutable=true, sized=true)]
pub struct ExclusiveDvDescriptorMap;

/// Mutable handle for a [`DeletionVectorDescriptor`] crossing the FFI boundary.
#[handle_descriptor(target=DeletionVectorDescriptor, mutable=true, sized=true)]
pub struct ExclusiveDvDescriptor;

/// Allocate an empty deletion vector descriptor map. The returned handle must be released
/// either by [`free_dv_descriptor_map`] or by [`update_table_txn_update_deletion_vectors`]
/// (which consumes the map).
#[unsafe(no_mangle)]
pub extern "C" fn dv_descriptor_map_new() -> Handle<ExclusiveDvDescriptorMap> {
    Box::new(DvDescriptorMap {
        inner: HashMap::new(),
    })
    .into()
}

/// Free a deletion vector descriptor map handle.
///
/// # Safety
///
/// Caller must pass a valid handle previously returned by [`dv_descriptor_map_new`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_dv_descriptor_map(map: Handle<ExclusiveDvDescriptorMap>) {
    unsafe { map.drop_handle() }
}

/// Free a deletion vector descriptor handle. Only call this if the descriptor has not been
/// consumed. [`dv_descriptor_map_insert`] consumes a descriptor handle regardless of its result.
///
/// # Safety
///
/// Caller must pass a valid descriptor handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_dv_descriptor(descriptor: Handle<ExclusiveDvDescriptor>) {
    unsafe { descriptor.drop_handle() }
}

// =============================================================================
// DV descriptor construction
// =============================================================================

/// Storage type for a [`DeletionVectorDescriptor`], mirroring the protocol-level
/// `storageType` field. Values match the protocol's single-character codes:
/// - `PersistedRelative` (`'u'`): the DV is stored on disk; path is reconstructed from the prefix +
///   z85-encoded UUID held in `path_or_inline_dv`
/// - `Inline` (`'i'`): the deletion vector is stored inline in the log
/// - `PersistedAbsolute` (`'p'`): the DV is stored at the absolute URL given by `path_or_inline_dv`
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelDvStorageType {
    /// `'u'` -- persisted DV with a relative `<prefix><z85-uuid>` reference.
    PersistedRelative = 0,
    /// `'i'` -- inline DV stored directly in the log.
    Inline = 1,
    /// `'p'` -- persisted DV with an absolute URL reference.
    PersistedAbsolute = 2,
}

impl From<KernelDvStorageType> for DeletionVectorStorageType {
    fn from(value: KernelDvStorageType) -> Self {
        match value {
            KernelDvStorageType::PersistedRelative => Self::PersistedRelative,
            KernelDvStorageType::Inline => Self::Inline,
            KernelDvStorageType::PersistedAbsolute => Self::PersistedAbsolute,
        }
    }
}

impl TryFrom<c_int> for KernelDvStorageType {
    type Error = KernelError;

    fn try_from(value: c_int) -> KernelResult<Self> {
        match value {
            0 => Ok(Self::PersistedRelative),
            1 => Ok(Self::Inline),
            2 => Ok(Self::PersistedAbsolute),
            _ => Err(KernelError::generic(format!(
                "invalid deletion vector storage type: {value}"
            ))),
        }
    }
}

/// Construct a [`DeletionVectorDescriptor`] from raw fields, for engines that author DV
/// files themselves and want to install them via [`update_table_txn_update_deletion_vectors`].
///
/// Field validation (storage-type rules, non-negative size/cardinality/offset, etc.) is
/// performed by [`DeletionVectorDescriptor::try_new`]; see its docs for the full contract.
/// Pass `has_offset = false` to omit the offset.
///
/// For persisted DVs, `offset` is the byte offset within the DV file at which the DV's
/// 4-byte big-endian size prefix begins. For a single-DV file, this is usually `1`
/// (skipping the version byte). Omitting the offset is only appropriate for single-DV files
/// where the size prefix begins immediately after the version byte.
///
/// # Safety
///
/// `path_or_inline_dv` and `engine` must be valid. Both are borrowed for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dv_descriptor_new(
    storage_type: c_int,
    path_or_inline_dv: KernelStringSlice,
    has_offset: bool,
    offset: i32,
    size_in_bytes: i32,
    cardinality: i64,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDvDescriptor>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let path = unsafe { TryFromStringSlice::try_from_slice(&path_or_inline_dv) };
        KernelDvStorageType::try_from(storage_type).and_then(|storage_type| {
            dv_descriptor_new_impl(
                storage_type,
                path,
                has_offset,
                offset,
                size_in_bytes,
                cardinality,
            )
        })
    });
    unsafe { result.into_extern_result(&engine) }
}

fn dv_descriptor_new_impl(
    storage_type: KernelDvStorageType,
    path: KernelResult<&str>,
    has_offset: bool,
    offset: i32,
    size_in_bytes: i32,
    cardinality: i64,
) -> KernelResult<Handle<ExclusiveDvDescriptor>> {
    let descriptor = DeletionVectorDescriptor::try_new(
        storage_type.into(),
        path?,
        has_offset.then_some(offset),
        size_in_bytes,
        cardinality,
    )?;
    Ok(Box::new(descriptor).into())
}

/// Insert a deletion vector descriptor into the map under the given data file path.
/// Consumes the descriptor handle regardless of whether the insertion succeeds. On error (e.g.
/// invalid `data_file_path`), the descriptor is dropped.
///
/// `data_file_path` must be the data-file path exactly as it appears in the scan
/// metadata produced by the kernel (the Add file action's `path` field). The kernel
/// matches against this string when applying the DV update; a typo causes
/// [`update_table_txn_update_deletion_vectors`] to return an error.
/// Re-inserting a descriptor for an existing path replaces the previous descriptor.
///
/// # Safety
///
/// All handles and `data_file_path` must be valid. This call mutably borrows `map`, borrows
/// `engine` and `data_file_path`, and unconditionally consumes `descriptor`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dv_descriptor_map_insert(
    mut map: Handle<ExclusiveDvDescriptorMap>,
    data_file_path: KernelStringSlice,
    descriptor: Handle<ExclusiveDvDescriptor>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<bool> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let descriptor = unsafe { descriptor.into_inner() };
        let map_ref = unsafe { map.as_mut() };
        let path_result = unsafe { TryFromStringSlice::try_from_slice(&data_file_path) };
        dv_descriptor_map_insert_impl(map_ref, path_result, *descriptor).map(|_| true)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

fn dv_descriptor_map_insert_impl(
    map: &mut DvDescriptorMap,
    data_file_path: KernelResult<&str>,
    descriptor: DeletionVectorDescriptor,
) -> KernelResult<()> {
    let path = data_file_path?;
    let owned_path = path.to_string();
    map.inner.insert(owned_path, descriptor);
    Ok(())
}

// =============================================================================
// Apply DV updates to a transaction
// =============================================================================

/// Stage deletion-vector update actions on an imperative transaction.
///
/// Returns `UnsupportedError` for a declarative transaction and `InvalidTransactionStateError`
/// for a transaction invalidated by `update_table_txn_add_files`. The caller retains ownership
/// of `txn` in both cases.
///
/// For every entry in `dv_map`, Kernel emits a Remove + Add action pair on commit. The Add
/// carries the new DV descriptor and preserves the original Add's row-level statistics.
/// During staging, every descriptor path must match a selected scan row with an accurate
/// `numRecords` statistic. Commit validates required AddFile fields, including a non-empty
/// path, non-negative size, and exact physical partition keys.
///
/// Consumes both `dv_map` and `scan_iter`. The engine should pass an iterator that covers
/// at least every file path mentioned in the map; extra files are ignored. If the map
/// references a path that does not appear in the iterator, the call returns an error and
/// leaves the transaction unchanged.
///
/// These updates use the `data_change` flag supplied to
/// [`crate::transaction::new_update_table_txn_builder`]. Pass `false` for maintenance operations
/// that preserve logical data.
///
/// # Safety
///
/// All handles must be valid. This call mutably borrows `txn`, borrows `engine`, and
/// unconditionally consumes both `dv_map` and `scan_iter`, including on error. Do not use or free
/// either consumed handle afterward. The caller must eventually commit or free `txn`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_update_deletion_vectors(
    mut txn: Handle<ExclusiveUpdateTableTransaction>,
    dv_map: Handle<ExclusiveDvDescriptorMap>,
    scan_iter: Handle<SharedScanMetadataIterator>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<bool> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let dv_map = unsafe { dv_map.into_inner() };
        let scan_iter = unsafe { scan_iter.into_inner() };
        let txn_ref = unsafe { txn.as_mut() }.imperative_mut()?;
        update_table_txn_update_deletion_vectors_impl(txn_ref, *dv_map, &scan_iter).map(|_| true)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

fn update_table_txn_update_deletion_vectors_impl(
    txn: &mut Transaction,
    dv_map: DvDescriptorMap,
    scan_iter: &crate::scan::ScanMetadataIterator,
) -> Result<()> {
    let mut guard = scan_iter.lock_iter()?;
    let files_iter = Transaction::scan_metadata_to_engine_data(&mut **guard);
    txn.stage_deletion_vector_updates(dv_map.inner, files_iter)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        assert_extern_result_error_with_message, error_only_engine_handle,
    };
    use crate::free_engine;

    #[test]
    fn kernel_dv_storage_type_maps_to_kernel_storage_type() {
        let cases = [
            (
                KernelDvStorageType::PersistedRelative,
                DeletionVectorStorageType::PersistedRelative,
            ),
            (
                KernelDvStorageType::Inline,
                DeletionVectorStorageType::Inline,
            ),
            (
                KernelDvStorageType::PersistedAbsolute,
                DeletionVectorStorageType::PersistedAbsolute,
            ),
        ];
        for (ffi, kernel) in cases {
            assert_eq!(DeletionVectorStorageType::from(ffi), kernel);
        }
    }

    #[test]
    fn kernel_dv_storage_type_rejects_invalid_discriminant() {
        let err = KernelDvStorageType::try_from(42).expect_err("expected error");
        assert!(
            err.to_string()
                .contains("invalid deletion vector storage type"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn dv_descriptor_new_round_trips_fields() {
        let handle = dv_descriptor_new_impl(
            KernelDvStorageType::PersistedAbsolute,
            Ok("file:///tmp/dv.bin"),
            true,
            7,
            42,
            9,
        )
        .expect("descriptor should be valid");
        let descriptor = unsafe { handle.into_inner() };

        assert_eq!(
            descriptor.storage_type,
            DeletionVectorStorageType::PersistedAbsolute
        );
        assert_eq!(descriptor.path_or_inline_dv, "file:///tmp/dv.bin");
        assert_eq!(descriptor.offset, Some(7));
        assert_eq!(descriptor.size_in_bytes, 42);
        assert_eq!(descriptor.cardinality, 9);
    }

    #[test]
    fn dv_descriptor_new_surfaces_kernel_validation_error() {
        let err = dv_descriptor_new_impl(KernelDvStorageType::Inline, Ok("ABC"), true, 0, 4, 1)
            .err()
            .expect("expected validation error");
        assert!(err.to_string().contains("inline"), "unexpected: {err}");
    }

    #[test]
    fn dv_descriptor_map_insert_invalid_path_does_not_insert() {
        let mut map = DvDescriptorMap {
            inner: HashMap::new(),
        };
        let descriptor = unsafe {
            dv_descriptor_new_impl(KernelDvStorageType::Inline, Ok("ABC"), false, 0, 4, 1)
                .expect("descriptor should be valid")
                .into_inner()
        };

        let result = dv_descriptor_map_insert_impl(
            &mut map,
            Err(KernelError::generic("bad data file path")),
            *descriptor,
        );

        assert!(result.is_err(), "insert should fail for an invalid path");
        assert!(map.inner.is_empty());
    }

    #[test]
    fn dv_descriptor_map_insert_invalid_utf8_consumes_descriptor() {
        let engine = error_only_engine_handle();
        let map = dv_descriptor_map_new();
        let descriptor =
            dv_descriptor_new_impl(KernelDvStorageType::Inline, Ok("ABC"), false, 0, 4, 1)
                .expect("descriptor should be valid");
        let invalid_utf8 = [0xff];
        let invalid_path = KernelStringSlice {
            ptr: invalid_utf8.as_ptr().cast(),
            len: invalid_utf8.len(),
        };

        let result = unsafe {
            dv_descriptor_map_insert(
                map.shallow_copy(),
                invalid_path,
                descriptor,
                engine.shallow_copy(),
            )
        };

        assert_extern_result_error_with_message(result, FFIKernelError::Utf8Error, None);
        unsafe {
            free_dv_descriptor_map(map);
            free_engine(engine);
        }
        // The extern call consumed the descriptor on error. Deliberately having no descriptor
        // cleanup here lets Miri's leak check catch consume-after-parse regressions.
    }
}
