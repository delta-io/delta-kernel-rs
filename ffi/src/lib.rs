//! FFI interface for the delta kernel
//!
//! Exposes that an engine needs to call from C/C++ to interface with kernel
//!
//! Fallible entry points report unwinding Rust panics as internal errors. A panic does not
//! roll back mutations or I/O: discard any partially modified state and follow each handle's
//! ownership contract when releasing it. Callbacks must not unwind across the C ABI.

#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
// we re-allow panics in tests
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

use std::default::Default;
use std::fmt;
use std::os::raw::{c_char, c_void};
use std::ptr::NonNull;
use std::sync::Arc;

use delta_kernel::actions::Protocol;
use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use delta_kernel::history_manager::{
    CommitAt, HistoryCommitType, first_version_after as kernel_first_version_after,
    get_earliest_commit as kernel_get_earliest_commit,
    latest_version_as_of as kernel_latest_version_as_of,
};
#[cfg(feature = "default-engine-base")]
use delta_kernel::object_store::ObjectStore;
use delta_kernel::schema::Schema;
use delta_kernel::snapshot::{
    CheckpointWriteResult, ChecksumWriteResult, LogSegmentStats, Snapshot, SnapshotRef,
};
use delta_kernel::{Engine, EngineData, FileStats, KernelResult, Version};
use delta_kernel_ffi_macros::handle_descriptor;
use tracing::trace;
use url::Url;
#[cfg(feature = "default-engine-base")]
use {
    delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor,
    std::collections::HashMap, std::num::NonZero,
};

use crate::panic::catch_panic;

// cbindgen doesn't understand our use of feature flags here, and by default it parses `mod handle`
// twice. So we tell it to ignore one of the declarations to avoid double-definition errors.
/// cbindgen:ignore
#[cfg(feature = "internal-api")]
pub mod handle;
#[cfg(not(feature = "internal-api"))]
pub(crate) mod handle;

use handle::Handle;

// The handle_descriptor macro needs this, because it needs to emit fully qualified type names. THe
// actual prod code could use `crate::`, but doc tests can't because they're not "inside" the crate.
// relies on `crate::`
extern crate self as delta_kernel_ffi;

mod alloc_stats;
mod panic;
mod type_descriptor;

pub mod checkpoint;
pub mod column_default;
pub mod commit_range;
pub mod delta_types;
mod domain_metadata;
pub use domain_metadata::{
    ClusteringColumnVisitor, ROW_TRACKING_INITIAL_HIGH_WATER_MARK, get_domain_metadata,
    get_domain_metadata_with_correlation_id, snapshot_row_tracking_high_water_mark,
    snapshot_row_tracking_high_water_mark_with_correlation_id, visit_clustering_columns,
    visit_clustering_columns_with_correlation_id, visit_domain_metadata,
    visit_domain_metadata_with_correlation_id,
};
pub mod engine_data;
pub mod engine_funcs;
pub mod error;
#[cfg(feature = "default-engine-base")]
pub mod rest_engine;
#[cfg(feature = "default-engine-base")]
pub mod table_changes;
use error::{AllocateError, ErrorAllocators, ExternResult, IntoExternResult};
#[cfg(feature = "delta-kernel-unity-catalog")]
pub mod delta_kernel_unity_catalog;
pub mod expressions;
pub use type_descriptor::FfiTypeDescriptor;
#[cfg(feature = "tracing")]
pub mod ffi_metrics;
#[cfg(feature = "tracing")]
pub mod ffi_tracing;
pub mod incremental_scan;
#[cfg(feature = "declarative-plans")]
pub mod log_compaction;
pub mod log_path;
pub mod log_segment;
#[cfg(feature = "declarative-plans")]
pub mod plans;
pub mod scan;
pub mod schema;
pub mod schema_visitor;
pub mod snapshot;
/// Preserves the `snapshot_hint` import path for Rust callers.
#[doc(hidden)]
pub use snapshot::hint as snapshot_hint;
pub use snapshot::{
    ExclusiveSnapshotBuilder, FfiIncrementalReplay, FfiSnapshotBuilder, free_snapshot_builder,
    get_snapshot_builder, get_snapshot_builder_from, snapshot_builder_build,
    snapshot_builder_with_correlation_id, snapshot_builder_with_incremental_crc_replay,
    snapshot_builder_with_log_tail, snapshot_builder_with_max_catalog_version,
    snapshot_builder_with_version,
};

#[cfg(test)]
mod ffi_test_utils;
#[cfg(feature = "test-ffi")]
pub mod test_ffi;
pub mod transaction;
use transaction::MutableCommitter;

pub(crate) type NullableCvoid = Option<NonNull<c_void>>;

/// Model iterators. This allows an engine to specify iteration however it likes, and we simply wrap
/// the engine functions. The engine retains ownership of the iterator.
#[repr(C)]
pub struct EngineIterator {
    /// Opaque data that will be iterated over. This data will be passed to the get_next function
    /// each time a next item is requested from the iterator
    data: NonNull<c_void>,
    /// A function that should advance the iterator and return the next time from the data
    /// If the iterator is complete, it should return null. It should be safe to
    /// call `get_next()` multiple times if it returns null.
    get_next: extern "C" fn(data: NonNull<c_void>) -> *const c_void,
}

impl Iterator for EngineIterator {
    // Todo: Figure out item type
    type Item = *const c_void;

    fn next(&mut self) -> Option<Self::Item> {
        let next_item = (self.get_next)(self.data);
        if next_item.is_null() {
            None
        } else {
            Some(next_item)
        }
    }
}

/// A borrowed slice passed across the FFI boundary.
///
/// The array and all borrowed storage reachable from its elements are valid only for the receiving
/// call or callback. The receiver must deep-copy any elements and borrowed payloads it retains. For
/// a non-empty slice, `ptr` must address `len` aligned, initialized values. A zero-length slice is
/// empty whether `ptr` is null or non-null.
///
/// Note that we _explicitly_ do not implement `Copy` on this struct despite all types being `Copy`,
/// to avoid accidental misuse of the pointer.
#[repr(C)]
pub struct FfiSlice<T> {
    /// Pointer to the first element, or any pointer value when `len` is zero.
    pub ptr: *const T,
    /// Number of elements in the slice.
    pub len: usize,
}

impl<T> Clone for FfiSlice<T> {
    fn clone(&self) -> Self {
        Self {
            ptr: self.ptr,
            len: self.len,
        }
    }
}

impl<T> fmt::Debug for FfiSlice<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FfiSlice")
            .field("ptr", &self.ptr)
            .field("len", &self.len)
            .finish()
    }
}

impl<T> FfiSlice<T> {
    /// Creates an empty borrowed FFI slice.
    pub fn empty() -> Self {
        Self {
            ptr: std::ptr::null(),
            len: 0,
        }
    }

    /// Creates a borrowed FFI slice from a source slice.
    ///
    /// # Safety
    ///
    /// Caller must guarantee that `source` remains valid for every use of the returned slice.
    pub(crate) unsafe fn new_unsafe(source: &[T]) -> Self {
        Self {
            ptr: source.as_ptr(),
            len: source.len(),
        }
    }

    /// Borrows the pointed-to values as a Rust slice.
    ///
    /// # Errors
    ///
    /// Returns an error when `len` is nonzero and `ptr` is null.
    ///
    /// # Safety
    ///
    /// For nonzero `len`, `ptr` must be aligned and address `len` initialized values. The backing
    /// storage must remain valid for the lifetime of the returned slice.
    pub(crate) unsafe fn try_as_slice(&self) -> KernelResult<&[T]> {
        if self.len == 0 {
            return Ok(&[]);
        }
        if self.ptr.is_null() {
            return Err(delta_kernel::KernelError::generic(format!(
                "slice pointer is null with length {}",
                self.len
            )));
        }
        Ok(unsafe { std::slice::from_raw_parts(self.ptr, self.len) })
    }

    /// Converts this value into a borrowed Rust slice.
    ///
    /// # Safety
    ///
    /// The pointer must still be valid and reference `len` initialized values.
    #[cfg(test)]
    unsafe fn as_ref(&self) -> &[T] {
        unsafe { self.try_as_slice() }.unwrap()
    }
}

/// Returns a borrowed pointer to `value`, or null when it is absent.
///
/// The returned pointer does not extend the lifetime of the referenced value.
pub(crate) fn optional_pointer<T>(value: Option<&T>) -> *const T {
    value.map_or(std::ptr::null(), std::ptr::from_ref)
}

/// A non-owned slice of a UTF8 string, intended for arg-passing between kernel and engine. The
/// slice is only valid until the function it was passed into returns, and should not be copied.
///
/// # Safety
///
/// Intentionally not Copy, Clone, Send, nor Sync.
///
/// Whoever instantiates the struct must ensure it does not outlive the data it points to. The
/// compiler cannot help us here, because raw pointers don't have lifetimes. A good rule of thumb is
/// to always use the `kernel_string_slice` macro to create string slices, and to avoid returning
/// a string slice from a code block or function (since the move risks over-extending its lifetime):
///
/// ```ignore
/// # // Ignored because this code is pub(crate) and doc tests cannot compile it
/// let dangling_slice = {
///     let tmp = String::from("tmp");
///     kernel_string_slice!(tmp)
/// }
/// ```
///
/// Meanwhile, the callee must assume that the slice is only valid until the function returns, and
/// must not retain any references to the slice or its data that might outlive the function call.
#[repr(C)]
pub struct KernelStringSlice {
    ptr: *const c_char,
    len: usize,
}
impl KernelStringSlice {
    /// Creates a new string slice from a source string. This method is dangerous and can easily
    /// lead to use-after-free scenarios. The [`kernel_string_slice`] macro should be preferred as a
    /// much safer alternative.
    ///
    /// # Safety
    ///
    /// Caller affirms that the source will outlive the statement that creates this slice. The
    /// compiler cannot help as raw pointers do not have lifetimes that the compiler can
    /// verify. Thus, e.g., the following incorrect code would compile and leave `s` dangling,
    /// because the unnamed string arg is dropped as soon as the statement finishes executing.
    ///
    /// ```ignore
    /// # // Ignored because this code is pub(crate) and doc tests cannot compile it
    /// let s = KernelStringSlice::new_unsafe(String::from("bad").as_str());
    /// ```
    pub(crate) unsafe fn new_unsafe(source: &str) -> Self {
        let source = source.as_bytes();
        Self {
            ptr: source.as_ptr().cast(),
            len: source.len(),
        }
    }

    /// Copies this borrowed UTF-8 slice into an owned string.
    ///
    /// # Safety
    ///
    /// For nonzero `len`, `ptr` must address `len` initialized bytes and remain valid for the
    /// duration of this call.
    pub(crate) unsafe fn try_to_string(&self) -> KernelResult<String> {
        if self.len == 0 {
            return Ok(String::new());
        }
        if self.ptr.is_null() {
            return Err(delta_kernel::KernelError::generic(format!(
                "string pointer is null with length {}",
                self.len
            )));
        }
        let value: &str = unsafe { TryFromStringSlice::try_from_slice(self) }?;
        Ok(value.to_string())
    }

    pub(crate) fn empty() -> Self {
        KernelStringSlice {
            ptr: NonNull::<u8>::dangling().as_ptr().cast(),
            len: 0,
        }
    }
}

/// A non-owned slice of raw bytes, intended for arg-passing between kernel and engine.
///
/// Like [`KernelStringSlice`], the pointed-to data must outlive the slice itself, and the slice
/// must not be retained beyond the foreign function call it was passed into.
#[repr(C)]
pub struct KernelBytesSlice {
    ptr: *const u8,
    len: usize,
}

impl KernelBytesSlice {
    /// Creates a new bytes slice from a source byte slice.
    ///
    /// # Safety
    /// Caller must guarantee that the source will outlive the created KernelBytesSlice.
    pub(crate) unsafe fn new_unsafe(source: &[u8]) -> Self {
        Self {
            ptr: source.as_ptr(),
            len: source.len(),
        }
    }

    /// Returns the borrowed bytes.
    ///
    /// # Errors
    ///
    /// Returns an error when `ptr` is null and `len` is not zero.
    ///
    /// # Safety
    ///
    /// For nonzero `len`, `ptr` must address `len` initialized bytes and remain valid for the
    /// returned slice's lifetime.
    pub(crate) unsafe fn try_as_slice(&self) -> KernelResult<&[u8]> {
        if self.len == 0 {
            return Ok(&[]);
        }
        if self.ptr.is_null() {
            return Err(delta_kernel::KernelError::generic(format!(
                "byte pointer is null with length {}",
                self.len
            )));
        }
        Ok(unsafe { std::slice::from_raw_parts(self.ptr, self.len) })
    }
}

/// A borrowed slice of signed 64-bit integers.
pub type KernelI64Slice = FfiSlice<i64>;

/// FFI-safe implementation for Rust's `Option<T>`
#[derive(PartialEq, Debug)]
#[repr(C)]
pub enum OptionalValue<T> {
    Some(T),
    None,
}

impl<T> From<Option<T>> for OptionalValue<T> {
    fn from(item: Option<T>) -> Self {
        match item {
            Some(value) => OptionalValue::Some(value),
            None => OptionalValue::None,
        }
    }
}

impl<T> From<OptionalValue<T>> for Option<T> {
    fn from(value: OptionalValue<T>) -> Self {
        match value {
            OptionalValue::Some(value) => Some(value),
            OptionalValue::None => None,
        }
    }
}

impl<'a, T> From<&'a OptionalValue<T>> for Option<&'a T> {
    fn from(value: &'a OptionalValue<T>) -> Self {
        match value {
            OptionalValue::Some(value) => Some(value),
            OptionalValue::None => None,
        }
    }
}

/// Creates a new [`KernelStringSlice`] from a string reference (which must be an identifier, to
/// ensure it is not immediately dropped). This is the safest way to create a kernel string slice.
///
/// NOTE: It is still possible to misuse the resulting kernel string slice in unsafe ways, such as
/// returning it from the function or code block that owns the string reference.
macro_rules! kernel_string_slice {
    ( $source:ident ) => {{
        // Safety: A named source cannot immediately go out of scope, so the resulting slice must
        // remain valid at least that long. Any dangerous situations will arise from the subsequent
        // misuse of this string slice, not from its creation.
        //
        // NOTE: The `do_it` wrapper avoids an "unnecessary `unsafe` block" clippy warning in case
        // the invocation site of this macro is already in an `unsafe` block. We can't just disable
        // the warning with #[allow(unused_unsafe)] because expression annotation is unstable rust.
        fn do_it(s: &str) -> $crate::KernelStringSlice {
            unsafe { $crate::KernelStringSlice::new_unsafe(s) }
        }
        do_it(&$source)
    }};
}
pub(crate) use kernel_string_slice;

/// Similar to [`kernel_string_slice!`](kernel_string_slice), this macro provides a safer way to
/// construct a KernelBytesSlice.
///
/// Refer to [`kernel_string_slice!`](kernel_string_slice) for safety and implementation
/// notes.
macro_rules! kernel_bytes_slice {
    ( $source:ident ) => {{
        fn do_it(b: &[u8]) -> $crate::KernelBytesSlice {
            unsafe { $crate::KernelBytesSlice::new_unsafe(b) }
        }
        do_it(&$source)
    }};
}
pub(crate) use kernel_bytes_slice;

trait TryFromStringSlice<'a>: Sized {
    unsafe fn try_from_slice(slice: &'a KernelStringSlice) -> KernelResult<Self>;
}

impl<'a> TryFromStringSlice<'a> for String {
    /// Converts a kernel string slice into a `String`.
    ///
    /// # Safety
    ///
    /// The slice must be a valid (non-null) pointer, and must point to the indicated number of
    /// valid utf8 bytes.
    unsafe fn try_from_slice(slice: &'a KernelStringSlice) -> KernelResult<Self> {
        let slice: &str = unsafe { TryFromStringSlice::try_from_slice(slice) }?;
        Ok(slice.into())
    }
}

impl<'a> TryFromStringSlice<'a> for &'a str {
    /// Converts a kernel string slice into a borrowed `str`. The result does not outlive the kernel
    /// string slice it came from.
    ///
    /// # Safety
    ///
    /// The slice must be a valid (non-null) pointer, and must point to the indicated number of
    /// valid utf8 bytes.
    unsafe fn try_from_slice(slice: &'a KernelStringSlice) -> KernelResult<Self> {
        let slice = unsafe { std::slice::from_raw_parts(slice.ptr.cast(), slice.len) };
        Ok(std::str::from_utf8(slice)?)
    }
}

/// Allow engines to allocate strings of their own type. the contract of calling a passed allocate
/// function is that `kernel_str` is _only_ valid until the return from this function
pub type AllocateStringFn = extern "C" fn(kernel_str: KernelStringSlice) -> NullableCvoid;

/// Lets an engine copy borrowed bytes into its own memory. `kernel_bytes` is valid only for the
/// duration of the callback.
pub type AllocateBytesFn = extern "C" fn(kernel_bytes: KernelBytesSlice) -> NullableCvoid;

/// Lets an engine copy borrowed physical column names into its own memory. The array and its nested
/// slices are valid only for the duration of the callback.
pub type AllocateColumnNamesFn =
    extern "C" fn(column_names: delta_types::FfiColumnNameArray) -> NullableCvoid;

/// An opaque type that rust will understand as a string. This can be obtained by calling
/// [`allocate_kernel_string`] with a [`KernelStringSlice`]
#[handle_descriptor(target=String, mutable=true, sized=true)]
pub struct ExclusiveRustString;

/// Allow engines to create an opaque pointer that Rust will understand as a String. Returns an
/// error if the slice contains invalid utf-8 data.
///
/// # Safety
///
/// `error_allocators` must be non-null, aligned, and point to an initialized [`ErrorAllocators`]
/// for this call. Its callbacks and context must satisfy [`ErrorAllocators`]'s requirements until
/// this call returns.
///
/// Caller is responsible for passing a valid KernelStringSlice
#[unsafe(no_mangle)]
pub unsafe extern "C" fn allocate_kernel_string(
    kernel_str: KernelStringSlice,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<Handle<ExclusiveRustString>> {
    let result = catch_panic(|| allocate_kernel_string_impl(kernel_str));
    unsafe { result.into_extern_result(&*error_allocators) }
}

fn allocate_kernel_string_impl(
    kernel_str: KernelStringSlice,
) -> KernelResult<Handle<ExclusiveRustString>> {
    let s = unsafe { String::try_from_slice(&kernel_str) }?;
    Ok(Box::new(s).into())
}

/// A kernel-allocated type representing an owned byte buffer. This can be obtained by
/// calling [`allocate_kernel_bytes`] with a [`KernelBytesSlice`]. Kernel takes ownership of the
/// handle when it consumes the bytes and the engine must not use the handle afterwards.
#[cfg(feature = "declarative-plans")]
#[handle_descriptor(target=Vec<u8>, mutable=true, sized=true)]
pub struct ExclusiveRustBytes;

/// Allow engines to create an opaque pointer to [`ExclusiveRustBytes`] by copying the provided
/// `bytes` into kernel-owned memory.
///
/// # Safety
///
/// Caller is responsible for passing a valid [`KernelBytesSlice`] whose pointer references at least
/// `len` readable bytes. The slice only needs to remain valid until after this call returns.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn allocate_kernel_bytes(
    bytes: KernelBytesSlice,
) -> Handle<ExclusiveRustBytes> {
    let copied = if bytes.len == 0 {
        Vec::new()
    } else {
        unsafe { std::slice::from_raw_parts(bytes.ptr, bytes.len) }.to_vec()
    };
    Box::new(copied).into()
}

// Put KernelBoolSlice in a sub-module, with non-public members, so rust code cannot instantiate it
// directly. It can only be created by converting `From<Vec<bool>>`.
mod private {
    use std::ptr::NonNull;

    use crate::handle::BoxExt;

    /// Convert a `Vec<T>` into a thin `(ptr, len)` pair, shrinking capacity to `len`.
    ///
    /// Pair with [`Vec::from_raw_parts(ptr.as_ptr(), len, len)`](Vec::from_raw_parts).
    fn vec_into_ffi_ptr<T>(val: Vec<T>) -> (NonNull<T>, usize) {
        let ptr = BoxExt::into_non_null(val.into_boxed_slice());
        (ptr.cast(), ptr.len())
    }

    /// Represents an owned slice of boolean values allocated by the kernel. Any time the engine
    /// receives a `KernelBoolSlice` as a return value from a kernel method, engine is responsible
    /// to free that slice, by calling [super::free_bool_slice] exactly once.
    #[repr(C)]
    pub struct KernelBoolSlice {
        ptr: NonNull<bool>,
        len: usize,
    }

    /// An owned slice of u64 row indexes allocated by the kernel. The engine is responsible for
    /// freeing this slice by calling [super::free_row_indexes] once.
    #[repr(C)]
    pub struct KernelRowIndexArray {
        ptr: NonNull<u64>,
        len: usize,
    }

    /// An owned byte buffer allocated by the kernel. Any time the engine receives a
    /// `KernelOwnedBytes` as a return value from a kernel method, the engine owns the buffer and
    /// must free it by calling [super::free_kernel_bytes] exactly once.
    #[cfg(feature = "declarative-plans")]
    #[repr(C)]
    pub struct KernelOwnedBytes {
        ptr: NonNull<u8>,
        len: usize,
    }

    #[cfg(feature = "declarative-plans")]
    impl KernelOwnedBytes {
        /// Converts this buffer back into a `Vec<u8>`.
        ///
        /// # Safety
        ///
        /// The buffer must have been originally created `From<Vec<u8>>`, and must not have already
        /// been consumed by a previous call to this method.
        pub unsafe fn into_vec(self) -> Vec<u8> {
            if self.len == 0 {
                Default::default()
            } else {
                unsafe { Vec::from_raw_parts(self.ptr.as_ptr(), self.len, self.len) }
            }
        }
    }

    #[cfg(feature = "declarative-plans")]
    impl From<Vec<u8>> for KernelOwnedBytes {
        fn from(val: Vec<u8>) -> Self {
            let (ptr, len) = vec_into_ffi_ptr(val);
            KernelOwnedBytes { ptr, len }
        }
    }

    /// # Safety
    ///
    /// The engine assumes ownership of the buffer memory when kernel passes it a
    /// [KernelOwnedBytes], but must only free it by calling [super::free_kernel_bytes]. Since the
    /// global allocator is threadsafe, it doesn't matter which engine thread invokes that method.
    #[cfg(feature = "declarative-plans")]
    unsafe impl Send for KernelOwnedBytes {}
    /// # Safety
    ///
    /// If engine chooses to leverage concurrency, engine is responsible to prevent data races.
    #[cfg(feature = "declarative-plans")]
    unsafe impl Sync for KernelOwnedBytes {}

    impl KernelBoolSlice {
        /// Creates an empty slice.
        pub fn empty() -> KernelBoolSlice {
            KernelBoolSlice {
                ptr: NonNull::dangling(),
                len: 0,
            }
        }

        /// Converts this slice back into a `Vec<bool>`.
        ///
        /// # Safety
        ///
        /// The slice must have been originally created `From<Vec<bool>>`, and must not have been
        /// already been consumed by a previous call to this method.
        pub unsafe fn as_ref(&self) -> &[bool] {
            if self.len == 0 {
                Default::default()
            } else {
                unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
            }
        }

        /// Converts this slice back into a `Vec<bool>`.
        ///
        /// # Safety
        ///
        /// The slice must have been originally created `From<Vec<bool>>`, and must not have been
        /// already been consumed by a previous call to this method.
        pub unsafe fn into_vec(self) -> Vec<bool> {
            if self.len == 0 {
                Default::default()
            } else {
                unsafe { Vec::from_raw_parts(self.ptr.as_ptr(), self.len, self.len) }
            }
        }
    }

    impl From<Vec<bool>> for KernelBoolSlice {
        fn from(val: Vec<bool>) -> Self {
            let (ptr, len) = vec_into_ffi_ptr(val);
            KernelBoolSlice { ptr, len }
        }
    }

    /// # Safety
    ///
    /// Whenever kernel passes a [KernelBoolSlice] to engine, engine assumes ownership of the slice
    /// memory, but must only free it by calling [super::free_bool_slice]. Since the global
    /// allocator is threadsafe, it doesn't matter which engine thread invokes that method.
    unsafe impl Send for KernelBoolSlice {}
    /// # Safety
    ///
    /// This follows the same contract as KernelBoolSlice above, engine assumes ownership of the
    /// slice memory, but must only free it by calling [super::free_row_indexes]. It does not matter
    /// from which thread the engine invoke that method
    unsafe impl Send for KernelRowIndexArray {}

    /// # Safety
    ///
    /// If engine chooses to leverage concurrency, engine is responsible to prevent data races.
    unsafe impl Sync for KernelBoolSlice {}
    /// # Safety
    ///
    /// If engine chooses to leverage concurrency, engine is responsible to prevent data races.
    /// Same contract as KernelBoolSlice above
    unsafe impl Sync for KernelRowIndexArray {}

    impl KernelRowIndexArray {
        /// Converts this slice back into a `Vec<u64>`.
        ///
        /// # Safety
        ///
        /// The slice must have been originally created `From<Vec<u64>>`, and must not have
        /// already been consumed by a previous call to this method.
        pub unsafe fn into_vec(self) -> Vec<u64> {
            unsafe { Vec::from_raw_parts(self.ptr.as_ptr(), self.len, self.len) }
        }

        /// Creates an empty slice.
        pub fn empty() -> KernelRowIndexArray {
            Self {
                ptr: NonNull::dangling(),
                len: 0,
            }
        }
    }

    impl From<Vec<u64>> for KernelRowIndexArray {
        fn from(vec: Vec<u64>) -> Self {
            let (ptr, len) = vec_into_ffi_ptr(vec);
            KernelRowIndexArray { ptr, len }
        }
    }
}
#[cfg(feature = "declarative-plans")]
pub use private::KernelOwnedBytes;
pub use private::{KernelBoolSlice, KernelRowIndexArray};

/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_bool_slice(slice: KernelBoolSlice) {
    let vec = unsafe { slice.into_vec() };
    trace!("Dropping bool slice. It is {vec:#?}");
}

/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_row_indexes(slice: KernelRowIndexArray) {
    let _ = unsafe { slice.into_vec() };
}

/// Free a [`KernelOwnedBytes`] buffer obtained from kernel.
///
/// # Safety
///
/// Caller is responsible for passing a valid buffer, and must not use it again afterwards.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_kernel_bytes(bytes: KernelOwnedBytes) {
    let _ = unsafe { bytes.into_vec() };
}

// TODO: Do we want this handle at all? Perhaps we should just _always_ pass raw *mut c_void
// pointers that are the engine data? Even if we want the type, should it be a shared handle
// instead?
/// an opaque struct that encapsulates data read by an engine. this handle can be passed back into
/// some kernel calls to operate on the data, or can be converted into the raw data as read by the
/// [`delta_kernel::Engine`] by calling [`get_raw_engine_data`]
///
/// [`get_raw_engine_data`]: crate::engine_data::get_raw_engine_data
#[handle_descriptor(target=dyn EngineData, mutable=true)]
pub struct ExclusiveEngineData;

/// Drop an `ExclusiveEngineData`.
///
/// # Safety
///
/// Caller is responsible for passing a valid handle as engine_data
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_engine_data(engine_data: Handle<ExclusiveEngineData>) {
    unsafe { engine_data.drop_handle() }
}

/// An engine and the connector callbacks used to return its FFI errors.
pub trait ExternEngine: Send + Sync {
    /// Returns a shared reference to the engine used for Kernel operations.
    fn engine(&self) -> Arc<dyn Engine>;
    /// Returns the registered allocator for errors from operations using this engine.
    fn error_allocator(&self) -> &dyn AllocateError;
}

#[handle_descriptor(target=dyn ExternEngine, mutable=false)]
pub struct SharedExternEngine;

#[cfg(feature = "default-engine-base")]
struct ExternEngineVtable {
    // Actual engine instance to use
    engine: Arc<dyn Engine>,
    error_allocators: ErrorAllocators,
}

#[cfg(feature = "default-engine-base")]
impl Drop for ExternEngineVtable {
    fn drop(&mut self) {
        trace!("dropping engine interface");
    }
}

#[cfg(feature = "default-engine-base")]
impl ExternEngine for ExternEngineVtable {
    fn engine(&self) -> Arc<dyn Engine> {
        self.engine.clone()
    }
    fn error_allocator(&self) -> &dyn AllocateError {
        &self.error_allocators
    }
}

/// # Safety
///
/// Caller is responsible for passing a valid path pointer.
unsafe fn unwrap_and_parse_path_as_url(path: KernelStringSlice) -> KernelResult<Url> {
    let path: &str = unsafe { TryFromStringSlice::try_from_slice(&path) }?;
    delta_kernel::try_parse_uri(path)
}

/// How [`FfiEngineBuilder`] resolves an [`ObjectStore`](delta_kernel::object_store::ObjectStore) at
/// build time.
#[cfg(feature = "default-engine-base")]
#[derive(Default)]
pub(crate) enum ObjectStoreBackend {
    /// `url` and [`builder_with_option`] keys are passed to [`store_from_url_opts`].
    #[default]
    UrlScheme,
    /// REST file API; configured via [`builder_with_rest_object_store`].
    Rest(Box<rest_engine::RestBuilderState>),
}

/// A builder that allows setting options on the `Engine` before actually building it.
///
/// For a normal object store backend, `url` is the table storage location (`s3://…`, `file://…`).
/// For REST, call [`builder_with_rest_object_store`] with a [`rest_engine::CRestEndpointConfig`]
/// and set `url` to the REST service base URL; see [`rest_engine`] for TLS and auth options.
#[cfg(feature = "default-engine-base")]
pub struct FfiEngineBuilder {
    url: Url,
    error_allocators: ErrorAllocators,
    options: HashMap<String, String>,
    object_store_backend: ObjectStoreBackend,
    /// The task executor the engine runs its async work on.
    executor: EngineExecutor,
    /// Read-path I/O concurrency config for the JSON and Parquet handlers. `None` fields fall back
    /// to the engine's defaults.
    io_config: IoConcurrencyConfig,
}

#[cfg(feature = "default-engine-base")]
#[derive(Default, Clone)]
pub(crate) struct IoConcurrencyConfig {
    /// Maximum number of files read concurrently (file-level readahead depth). `None` uses the
    /// engine default.
    buffer_size: Option<NonZero<usize>>,
    /// Maximum number of rows per yielded batch. `None` uses the engine default.
    batch_size: Option<NonZero<usize>>,
}

/// Which task executor [`builder_build`] gives the engine. The last executor call on a builder
/// wins.
#[cfg(feature = "default-engine-base")]
#[derive(Default)]
pub(crate) enum EngineExecutor {
    /// A new single-threaded background executor, owned by the engine.
    #[default]
    Background,
    /// A new multi-threaded runtime, owned by the engine.
    OwnedMultiThread(MultithreadedExecutorConfig),
    /// An executor shared with other engines through a [`SharedTaskExecutor`] handle.
    Shared(Arc<TokioMultiThreadExecutor>),
}

#[cfg(feature = "default-engine-base")]
#[derive(Clone)]
pub(crate) struct MultithreadedExecutorConfig {
    /// Number of worker threads for the tokio runtime. `None` uses Tokio's default.
    worker_threads: Option<usize>,
    /// Maximum number of threads for blocking operations. `None` uses Tokio's default.
    max_blocking_threads: Option<usize>,
}

#[cfg(feature = "default-engine-base")]
impl FfiEngineBuilder {
    fn set_option(&mut self, key: String, val: String) {
        self.options.insert(key, val);
    }
}

/// An opaque handle with exclusive (Box-like) ownership of a [`FfiEngineBuilder`].
#[cfg(feature = "default-engine-base")]
#[handle_descriptor(target=FfiEngineBuilder, mutable=true, sized=true)]
pub struct ExclusiveEngineBuilder;

/// Get a builder that can be used to construct an engine. The function
/// [`builder_with_option`] can be used to set options on the builder prior to constructing the
/// actual engine. The caller owns the returned builder and must eventually pass it to either
/// [`builder_build`] or [`free_engine_builder`].
///
/// # Safety
///
/// `error_allocators` must be non-null, aligned, and point to an initialized [`ErrorAllocators`]
/// for this call. The table is copied; its callbacks and context must satisfy [`ErrorAllocators`]'s
/// requirements for the lifetime of the returned builder and any engine built from it.
/// Caller is responsible for passing a valid path pointer.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_engine_builder(
    path: KernelStringSlice,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<Handle<ExclusiveEngineBuilder>> {
    let error_allocators = unsafe { *error_allocators };
    let result = catch_panic(|| {
        let url = unsafe { unwrap_and_parse_path_as_url(path) };
        get_engine_builder_impl(url, error_allocators)
    });
    unsafe { result.into_extern_result(&error_allocators) }
}

#[cfg(feature = "default-engine-base")]
fn get_engine_builder_impl(
    url: KernelResult<Url>,
    error_allocators: ErrorAllocators,
) -> KernelResult<Handle<ExclusiveEngineBuilder>> {
    let builder = Box::new(FfiEngineBuilder {
        url: url?,
        error_allocators,
        options: HashMap::default(),
        object_store_backend: ObjectStoreBackend::default(),
        executor: EngineExecutor::default(),
        io_config: IoConcurrencyConfig::default(),
    });
    Ok(builder.into())
}

/// Free an engine builder without building an engine.
///
/// # Safety
///
/// `builder` must be a valid handle returned by [`get_engine_builder`]. It is consumed and must not
/// be used or freed again after this call.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_engine_builder(builder: Handle<ExclusiveEngineBuilder>) {
    unsafe { builder.drop_handle() }
}

/// Set an option on the builder and return the updated builder handle on success.
///
/// # Errors
///
/// Returns an error if `key` or `value` is not valid UTF-8.
///
/// # Safety
///
/// Caller must pass a valid engine builder handle and valid slices for key and value. The builder
/// is consumed unconditionally and must not be used or freed after this call. On error, the
/// builder is dropped.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn builder_with_option(
    builder: Handle<ExclusiveEngineBuilder>,
    key: KernelStringSlice,
    value: KernelStringSlice,
) -> ExternResult<Handle<ExclusiveEngineBuilder>> {
    let error_allocators = unsafe { builder.as_ref() }.error_allocators;
    let result = catch_panic(|| {
        let mut builder = unsafe { builder.into_inner() };
        builder_with_option_impl(&mut builder, key, value).map(|_| builder.into())
    });
    unsafe { result.into_extern_result(&error_allocators) }
}
#[cfg(feature = "default-engine-base")]
fn builder_with_option_impl(
    builder: &mut FfiEngineBuilder,
    key: KernelStringSlice,
    value: KernelStringSlice,
) -> KernelResult<()> {
    let key = unsafe { String::try_from_slice(&key) }?;
    let value = unsafe { String::try_from_slice(&value) }?;
    builder.set_option(key, value);
    Ok(())
}

/// Configure the builder to use a multi-threaded executor instead of the default
/// single-threaded background executor. Replaces any executor set by an earlier executor call on
/// this builder.
///
/// # Parameters
/// - `builder`: The engine builder to configure.
/// - `worker_threads`: Number of worker threads. Pass 0 to use Tokio's default.
/// - `max_blocking_threads`: Maximum number of blocking threads. Pass 0 to use Tokio's default.
///
/// # Safety
///
/// Caller must pass a valid engine builder handle. The input handle is consumed; the returned
/// handle owns the builder with the executor configuration applied.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn builder_with_multithreaded_executor(
    builder: Handle<ExclusiveEngineBuilder>,
    worker_threads: usize,
    max_blocking_threads: usize,
) -> Handle<ExclusiveEngineBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    let worker_threads = (worker_threads != 0).then_some(worker_threads);
    let max_blocking_threads = (max_blocking_threads != 0).then_some(max_blocking_threads);

    builder.executor = EngineExecutor::OwnedMultiThread(MultithreadedExecutorConfig {
        worker_threads,
        max_blocking_threads,
    });
    builder.into()
}

/// An opaque handle with shared (Arc-like) ownership of a multi-threaded task executor that several
/// engines can run on.
///
/// The caller keeps the executor alive until nothing uses it: call [`free_task_executor`] only
/// after every builder configured with [`builder_with_task_executor`] has been built or released
/// with [`free_engine_builder`], and every engine built from those builders has been released with
/// [`free_engine`], along with the handles created from those engines, such as scan iterators.
/// Reference counting makes an earlier release memory safe; the ordering is meant to keep the
/// release that shuts the runtime down in a call the connector controls.
///
/// Whichever call releases the last reference must not run on a thread the executor itself runs or
/// inside an async context of any Tokio runtime: Tokio panics when a runtime is dropped there.
#[cfg(feature = "default-engine-base")]
#[handle_descriptor(target=TokioMultiThreadExecutor, mutable=false, sized=true)]
pub struct SharedTaskExecutor;

/// Create a multi-threaded task executor that engines can share through
/// [`builder_with_task_executor`].
///
/// Each engine built with [`builder_with_multithreaded_executor`] or with the default
/// single-threaded executor owns its own threads. A connector that keeps many engines alive, for
/// example one per table, can instead build them all on one executor, so the number of threads no
/// longer grows with the number of engines.
///
/// # Parameters
/// - `worker_threads`: Number of worker threads. Pass 0 to use Tokio's default.
/// - `max_blocking_threads`: Maximum number of blocking threads. Pass 0 to use Tokio's default,
///   which allows hundreds; pass a non-zero value to cap the executor's total thread count.
///
/// # Safety
///
/// `error_allocators` must be non-null, aligned, and point to an initialized [`ErrorAllocators`]
/// for this call. The caller owns the returned handle and must release it with
/// [`free_task_executor`].
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_multithreaded_task_executor(
    worker_threads: usize,
    max_blocking_threads: usize,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<Handle<SharedTaskExecutor>> {
    let error_allocators = unsafe { *error_allocators };
    let result = catch_panic(|| -> KernelResult<Handle<SharedTaskExecutor>> {
        let executor = TokioMultiThreadExecutor::new_owned_runtime(
            (worker_threads != 0).then_some(worker_threads),
            (max_blocking_threads != 0).then_some(max_blocking_threads),
        )?;
        Ok(Arc::new(executor).into())
    });
    unsafe { result.into_extern_result(&error_allocators) }
}

/// Configure the builder to run the engine on a shared executor instead of creating its own.
///
/// The builder takes its own reference to the executor by incrementing its reference count, and
/// the engine built from it keeps that reference. `executor` stays owned by the caller, who must
/// call [`free_task_executor`] only after every builder and engine using it has been released; see
/// [`SharedTaskExecutor`]. Replaces any executor set by an earlier executor call on this builder.
///
/// # Safety
///
/// Caller must pass a valid engine builder handle and a valid executor handle. The builder handle
/// is consumed; the returned handle owns the builder with the executor applied.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn builder_with_task_executor(
    builder: Handle<ExclusiveEngineBuilder>,
    executor: Handle<SharedTaskExecutor>,
) -> Handle<ExclusiveEngineBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    builder.executor = EngineExecutor::Shared(unsafe { executor.clone_as_arc() });
    builder.into()
}

/// Release the caller's reference to a shared executor.
///
/// # Safety
///
/// Caller must pass a valid executor handle and must not use it after this call. Call it only after
/// every builder and engine using the executor has been released. If it releases the last
/// reference, it must not run on a thread the executor itself runs or inside an async context of
/// any Tokio runtime; see [`SharedTaskExecutor`].
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_task_executor(executor: Handle<SharedTaskExecutor>) {
    unsafe { executor.drop_handle() }
}

/// Configure read-path I/O concurrency for the engine's JSON and Parquet handlers.
///
/// These control the `read_*_files` paths used during log replay and scans. JSON reads preserve
/// input file order regardless of these values; Parquet reads may emit files in any order while
/// preserving row order within each file.
///
/// # Parameters
/// - `builder`: The engine builder to configure.
/// - `buffer_size`: Maximum number of files read concurrently (file-level readahead depth). Higher
///   values overlap more object-store requests to hide latency, at the cost of more in-flight
///   memory. Pass 0 to use the engine default.
/// - `batch_size`: Maximum number of rows per yielded batch. Pass 0 to use the engine default.
///   Overall read memory usage is roughly proportional to `buffer_size * batch_size`.
///
/// # Safety
///
/// Caller must pass a valid engine builder handle. The input handle is consumed; the returned
/// handle owns the builder with the I/O configuration applied.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn builder_with_io_concurrency(
    builder: Handle<ExclusiveEngineBuilder>,
    buffer_size: usize,
    batch_size: usize,
) -> Handle<ExclusiveEngineBuilder> {
    let mut builder = unsafe { builder.into_inner() };
    // `NonZero::new` maps 0 -> `None`, which the engine reads as "use the default".
    builder.io_config = IoConcurrencyConfig {
        buffer_size: NonZero::new(buffer_size),
        batch_size: NonZero::new(batch_size),
    };
    builder.into()
}

/// Select a REST-backed object store. See [`rest_engine`] for setup, option keys, and callbacks.
///
/// # Errors
///
/// Returns an error if `endpoint_config` is null, contains invalid UTF-8, or omits a required
/// field.
///
/// # Safety
///
/// Caller must pass a valid builder handle and a non-null `endpoint_config`. The builder is
/// consumed unconditionally and must not be used or freed after this call. On error, the builder
/// is dropped. When `callback` is non-null, `context` must remain valid for the engine lifetime and
/// the callback must be safe to invoke from any thread concurrently (see
/// [`rest_engine::CAuthHeaderCallback`]).
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn builder_with_rest_object_store(
    builder: Handle<ExclusiveEngineBuilder>,
    endpoint_config: *const rest_engine::CRestEndpointConfig,
    callback: Option<rest_engine::CAuthHeaderCallback>,
    context: NullableCvoid,
) -> ExternResult<Handle<ExclusiveEngineBuilder>> {
    let error_allocators = unsafe { builder.as_ref() }.error_allocators;
    let result = catch_panic(|| {
        let mut builder = unsafe { builder.into_inner() };
        builder_with_rest_object_store_impl(&mut builder, endpoint_config, callback, context)
            .map(|_| builder.into())
    });
    unsafe { result.into_extern_result(&error_allocators) }
}

#[cfg(feature = "default-engine-base")]
fn builder_with_rest_object_store_impl(
    builder: &mut FfiEngineBuilder,
    endpoint_config: *const rest_engine::CRestEndpointConfig,
    callback: Option<rest_engine::CAuthHeaderCallback>,
    context: NullableCvoid,
) -> KernelResult<()> {
    // SAFETY: caller guarantees a non-null, valid `endpoint_config` for the duration of the call.
    let endpoint_config = unsafe { endpoint_config.as_ref() }
        .ok_or_else(|| delta_kernel::KernelError::generic("null CRestEndpointConfig pointer"))?;
    builder.object_store_backend =
        ObjectStoreBackend::Rest(Box::new(rest_engine::rest_builder_state_from_ffi(
            endpoint_config,
            callback,
            context,
            builder.error_allocators,
        )?));
    Ok(())
}

/// Consume the builder and return a default engine. The builder is consumed regardless of the
/// result and must not be used or freed after this call.
///
///
/// # Safety
///
/// Caller must pass a valid engine builder handle. The handle is consumed before any fallible work
/// and must not be used or freed after this call, regardless of the result.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn builder_build(
    builder: Handle<ExclusiveEngineBuilder>,
) -> ExternResult<Handle<SharedExternEngine>> {
    let error_allocators = unsafe { builder.as_ref() }.error_allocators;
    let result = catch_panic(|| {
        let builder_box = unsafe { builder.into_inner() };
        get_default_engine_impl(
            builder_box.url,
            builder_box.options,
            builder_box.object_store_backend,
            builder_box.executor,
            builder_box.io_config,
            error_allocators,
        )
    });
    unsafe { result.into_extern_result(&error_allocators) }
}

/// Creates a default engine for `path` and retains a copy of its error allocation callbacks.
///
/// Returns an engine handle, or an allocated error if the path or engine configuration is invalid.
///
/// # Safety
///
/// `error_allocators` must be non-null, aligned, and point to an initialized [`ErrorAllocators`]
/// for this call. Its callbacks and context must satisfy [`ErrorAllocators`]'s requirements for
/// the lifetime of the returned engine. `path` must reference readable memory for its length.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_default_engine(
    path: KernelStringSlice,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<Handle<SharedExternEngine>> {
    let error_allocators = unsafe { *error_allocators };
    let result = catch_panic(|| {
        let url = unsafe { unwrap_and_parse_path_as_url(path) };
        get_default_default_engine_impl(url, error_allocators)
    });
    unsafe { result.into_extern_result(&error_allocators) }
}

// get the default version of the default engine :)
#[cfg(feature = "default-engine-base")]
fn get_default_default_engine_impl(
    url: KernelResult<Url>,
    error_allocators: ErrorAllocators,
) -> KernelResult<Handle<SharedExternEngine>> {
    get_default_engine_impl(
        url?,
        Default::default(),
        ObjectStoreBackend::default(),
        EngineExecutor::default(),
        IoConcurrencyConfig::default(),
        error_allocators,
    )
}

/// Safety
///
/// Caller must free this handle to prevent memory leaks
#[cfg(feature = "default-engine-base")]
fn engine_to_handle(
    engine: Arc<dyn Engine>,
    error_allocators: ErrorAllocators,
) -> Handle<SharedExternEngine> {
    let engine: Arc<dyn ExternEngine> = Arc::new(ExternEngineVtable {
        engine,
        error_allocators,
    });
    engine.into()
}

/// Build the default engine on the task executor that `executor` selects.
#[cfg(feature = "default-engine-base")]
fn get_default_engine_impl(
    url: Url,
    options: HashMap<String, String>,
    object_store_backend: ObjectStoreBackend,
    executor: EngineExecutor,
    io_config: IoConcurrencyConfig,
    error_allocators: ErrorAllocators,
) -> KernelResult<Handle<SharedExternEngine>> {
    use delta_kernel_default_engine::storage::store_from_url_opts;

    let store = match object_store_backend {
        ObjectStoreBackend::UrlScheme => store_from_url_opts(&url, options)?,
        ObjectStoreBackend::Rest(rest) => {
            rest_engine::build_rest_object_store(&url, &options, rest.as_ref())?
        }
    };
    build_engine_from_store(store, executor, io_config, error_allocators)
}

/// Assemble a default engine from a pre-built [`ObjectStore`], applying executor and read-path I/O
/// tuning. Shared by the URL-scheme and REST engine builder paths.
#[cfg(feature = "default-engine-base")]
pub(crate) fn build_engine_from_store(
    store: Arc<dyn ObjectStore>,
    executor: EngineExecutor,
    io_config: IoConcurrencyConfig,
    error_allocators: ErrorAllocators,
) -> KernelResult<Handle<SharedExternEngine>> {
    use delta_kernel_default_engine::DefaultEngineBuilder;

    // The builder is generic over the executor type, so apply the shared I/O config via a generic
    // helper to each executor variant without naming the concrete builder type.
    fn apply_io_config<E>(
        builder: DefaultEngineBuilder<E>,
        io_config: &IoConcurrencyConfig,
    ) -> DefaultEngineBuilder<E> {
        let builder = match io_config.buffer_size {
            Some(buffer_size) => builder.with_buffer_size(buffer_size),
            None => builder,
        };
        match io_config.batch_size {
            Some(batch_size) => builder.with_batch_size(batch_size),
            None => builder,
        }
    }

    let engine: Arc<dyn Engine> = match executor {
        EngineExecutor::Background => {
            let builder = apply_io_config(DefaultEngineBuilder::new(store), &io_config);
            Arc::new(builder.build())
        }
        EngineExecutor::OwnedMultiThread(config) => {
            let executor = TokioMultiThreadExecutor::new_owned_runtime(
                config.worker_threads,
                config.max_blocking_threads,
            )?;
            let builder = DefaultEngineBuilder::new(store).with_task_executor(Arc::new(executor));
            Arc::new(apply_io_config(builder, &io_config).build())
        }
        EngineExecutor::Shared(executor) => {
            let builder = DefaultEngineBuilder::new(store).with_task_executor(executor);
            Arc::new(apply_io_config(builder, &io_config).build())
        }
    };

    Ok(engine_to_handle(engine, error_allocators))
}

/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_engine(engine: Handle<SharedExternEngine>) {
    trace!("engine released engine");
    unsafe { engine.drop_handle() }
}

#[handle_descriptor(target=Schema, mutable=false, sized=true)]
pub struct SharedSchema;

#[handle_descriptor(target=Snapshot, mutable=false, sized=true)]
pub struct SharedSnapshot;

/// Outcome of a checkpoint write performed via [`checkpoint_snapshot`].
///
/// `Written` indicates the kernel wrote a new checkpoint at this version and returns an
/// updated snapshot whose log segment reflects the new checkpoint. `AlreadyExists` indicates
/// a checkpoint at this version was already present (either pre-existed or was written by a
/// concurrent writer) and returns the original snapshot unchanged.
///
/// Both variants carry an owned `Handle<SharedSnapshot>` that the caller must release via
/// [`free_snapshot`].
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum FfiCheckpointWriteResult {
    Written(Handle<SharedSnapshot>),
    AlreadyExists(Handle<SharedSnapshot>),
}

impl FfiCheckpointWriteResult {
    fn from_kernel(result: CheckpointWriteResult, snapshot: SnapshotRef) -> Self {
        match result {
            CheckpointWriteResult::Written => Self::Written(snapshot.into()),
            CheckpointWriteResult::AlreadyExists => Self::AlreadyExists(snapshot.into()),
        }
    }
}

/// Outcome of a version checksum (CRC) write performed via [`snapshot_write_checksum`]. Mirrors
/// the kernel's [`ChecksumWriteResult`].
///
/// `Written` carries a snapshot whose log segment records the new CRC file. `AlreadyExists`
/// carries the input snapshot unchanged: a CRC file at this version was already present, either
/// listed in the input snapshot or found when writing (for example, written by another writer).
///
/// Both variants carry an owned `Handle<SharedSnapshot>` that the caller must release via
/// [`free_snapshot`].
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum FfiChecksumWriteResult {
    Written(Handle<SharedSnapshot>),
    AlreadyExists(Handle<SharedSnapshot>),
}

impl FfiChecksumWriteResult {
    fn from_kernel(result: ChecksumWriteResult, snapshot: SnapshotRef) -> Self {
        match result {
            ChecksumWriteResult::Written => Self::Written(snapshot.into()),
            ChecksumWriteResult::AlreadyExists => Self::AlreadyExists(snapshot.into()),
        }
    }
}

/// Checkpoint write configuration for [`checkpoint_snapshot`]. Mirrors the kernel's
/// [`CheckpointSpec`] and [`V2CheckpointConfig`] across the C ABI; see those types for the
/// authoritative semantics and constraints.
///
/// Pass `Option<&FfiCheckpointSpec>::None` to [`checkpoint_snapshot`] to let the kernel
/// auto-pick V1 or V2 based on the table's protocol features.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum FfiCheckpointSpec {
    /// See [`CheckpointSpec::V1`].
    V1,
    /// See [`V2CheckpointConfig::NoSidecar`].
    V2NoSidecar,
    /// See [`V2CheckpointConfig::WithSidecar`].
    V2WithSidecar {
        /// See [`V2CheckpointConfig::WithSidecar`]. `None` selects the kernel default hint.
        file_actions_per_sidecar_hint: OptionalValue<usize>,
    },
}

impl FfiCheckpointSpec {
    fn to_kernel(&self) -> CheckpointSpec {
        match self {
            FfiCheckpointSpec::V1 => CheckpointSpec::V1,
            FfiCheckpointSpec::V2NoSidecar => CheckpointSpec::V2(V2CheckpointConfig::NoSidecar),
            FfiCheckpointSpec::V2WithSidecar {
                file_actions_per_sidecar_hint,
            } => {
                // Forward the hint verbatim (including `Some(0)`) so the kernel applies the same
                // validation as a native `V2CheckpointConfig::WithSidecar`; `None` => kernel
                // default.
                let file_actions_per_sidecar_hint = match file_actions_per_sidecar_hint {
                    OptionalValue::Some(hint) => Some(*hint),
                    OptionalValue::None => None,
                };
                CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
                    file_actions_per_sidecar_hint,
                })
            }
        }
    }
}

#[handle_descriptor(target=Protocol, mutable=false, sized=true)]
pub struct SharedProtocol;

/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_snapshot(snapshot: Handle<SharedSnapshot>) {
    trace!("engine released snapshot");
    unsafe { snapshot.drop_handle() }
}

/// Perform a checkpoint write on the given snapshot. Mirrors the kernel's
/// [`delta_kernel::snapshot::Snapshot::checkpoint`] API across the C ABI.
///
/// Pass `Option<&FfiCheckpointSpec>::None` to let the kernel auto-pick V1 or V2 based on the
/// table's protocol features and emit an inline checkpoint with no sidecars. Pass `Some(&spec)`
/// to force a specific shape; see [`FfiCheckpointSpec`] for the available options.
///
/// Returns [`FfiCheckpointWriteResult::Written`] with the post-checkpoint snapshot (whose log
/// segment records the new checkpoint), or [`FfiCheckpointWriteResult::AlreadyExists`] with the
/// original snapshot when a checkpoint at this version was already present. In both branches the
/// caller owns the returned snapshot handle and must release it via [`free_snapshot`].
///
/// # Safety
///
/// Caller is responsible for passing valid handles. The `spec` pointer, if non-null, must point
/// to a valid `FfiCheckpointSpec` for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn checkpoint_snapshot(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    spec: Option<&FfiCheckpointSpec>,
) -> ExternResult<FfiCheckpointWriteResult> {
    let result = catch_panic(|| {
        let engine_ref = unsafe { engine.as_ref() };
        let snapshot_ref: SnapshotRef = unsafe { snapshot.clone_as_arc() };
        let kernel_spec = spec.map(|s| s.to_kernel());
        snapshot_ref
            .checkpoint(engine_ref.engine().as_ref(), kernel_spec.as_ref())
            .map(|(result, updated)| FfiCheckpointWriteResult::from_kernel(result, updated))
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Write a version checksum (CRC) file for the given snapshot's version. Mirrors the kernel's
/// [`delta_kernel::snapshot::Snapshot::write_checksum`] API across the C ABI; see it for how the
/// CRC is resolved and which tables cannot get one.
///
/// Writers should call this on the post-commit snapshot after every commit
/// (`committed_transaction_post_commit_snapshot`). If the transaction's read snapshot had a CRC at
/// its version (it was loaded at a version with a CRC file, or was itself a post-commit snapshot
/// holding one), the post-commit snapshot holds the new CRC in memory and the call only writes the
/// file. Otherwise the kernel replays part or all of the log to compute it.
///
/// Returns [`FfiChecksumWriteResult::Written`] with a snapshot that records the new CRC file, or
/// [`FfiChecksumWriteResult::AlreadyExists`] with the input snapshot when a CRC file at this
/// version was already present. Existing CRC files are never overwritten. In both branches the
/// caller owns the returned snapshot handle and must release it via [`free_snapshot`].
///
/// Fails with `FFIKernelError::ChecksumWriteUnsupported` when the table's state cannot be
/// summarized in a CRC (for example after an operation that kernel cannot replay incrementally);
/// a connector that writes CRCs best-effort can skip it.
///
/// # Safety
///
/// Caller is responsible for passing valid handles. Both are borrowed; the caller still owns and
/// releases them.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_write_checksum(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<FfiChecksumWriteResult> {
    let result = catch_panic(|| {
        let engine_ref = unsafe { engine.as_ref() };
        let snapshot_ref: SnapshotRef = unsafe { snapshot.clone_as_arc() };
        snapshot_ref
            .write_checksum(engine_ref.engine().as_ref())
            .map(|(result, snapshot)| FfiChecksumWriteResult::from_kernel(result, snapshot))
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Publish unpublished catalog commits on a catalog-managed snapshot.
///
/// The returned snapshot uses published paths for commits known to be published, even when no
/// commits need copying. Filesystem-managed snapshots with nothing to publish are unchanged.
/// Errors when unpublished commits exist but the table is not catalog-managed or the committer
/// is not a catalog committer. See [`Snapshot::publish`] for the publication contract.
///
/// Caller owns the returned handle ([`free_snapshot`]). The input snapshot is borrowed; the
/// committer is consumed (do not free). The returned snapshot carries the published watermark
/// used by subsequent catalog commits -- use it for the next
/// `update_table_txn_builder_build_with_committer` call or checkpoint.
///
/// # Safety
///
/// All handles must be valid. This call borrows `snapshot` and `engine` and unconditionally
/// consumes `committer`, including on error. Do not use or free `committer` afterward.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_publish_with_committer(
    snapshot: Handle<SharedSnapshot>,
    committer: Handle<MutableCommitter>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<SharedSnapshot>> {
    let engine_ref = unsafe { engine.as_ref() };
    let committer = unsafe { committer.into_inner() };
    let result = catch_panic(move || {
        let snapshot_ref: SnapshotRef = unsafe { snapshot.clone_as_arc() };
        snapshot_ref
            .publish(engine_ref.engine().as_ref(), committer.as_ref())
            .map(|updated| updated.into())
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Get the version of the specified snapshot
///
/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn version(snapshot: Handle<SharedSnapshot>) -> u64 {
    let snapshot = unsafe { snapshot.as_ref() };
    snapshot.version()
}

/// Get the timestamp of the specified snapshot in milliseconds since the Unix epoch.
///
/// When In-Commit Timestamp (ICT) is enabled, returns the ICT value from the commit's
/// `CommitInfo` action. Otherwise, falls back to the filesystem last-modified time of
/// the latest commit file.
///
/// Returns an error if the commit file is missing, the ICT configuration is invalid, or the
/// ICT value cannot be read.
///
/// # Safety
///
/// Caller is responsible for passing valid snapshot handle and engine handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_timestamp(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<i64> {
    let result = catch_panic(|| {
        let engine_ref = unsafe { engine.as_ref() };
        let snapshot = unsafe { snapshot.as_ref() };
        snapshot
            .reader()
            .get_timestamp(engine_ref.engine().as_ref())
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Statistics for the original commit files in a snapshot's log segment.
///
/// Includes published and staged commits after the checkpoint. Excludes log compactions, even
/// when scans read them in place of the commits they cover, as well as checkpoints, sidecars,
/// CRCs, and commits retained only for timestamp lookup.
#[derive(Debug, PartialEq, Eq)]
#[repr(C)]
pub struct FfiLogSegmentStats {
    /// Number of original commit files.
    pub num_commit_files: u64,
    /// Sum of the original commit file sizes in bytes.
    pub total_commit_file_bytes: u64,
}

impl From<LogSegmentStats> for FfiLogSegmentStats {
    fn from(stats: LogSegmentStats) -> Self {
        Self {
            num_commit_files: stats.num_commit_files,
            total_commit_file_bytes: stats.total_commit_file_bytes,
        }
    }
}

/// Returns original commit file statistics from `snapshot` without I/O.
///
/// Borrows both handles. Uses `engine` only to allocate errors. The returned value needs no
/// release. Returns zero counts and bytes when a checkpoint covers the entire snapshot.
///
/// # Errors
///
/// Returns an error if the total commit file size exceeds `u64::MAX`.
/// Returns [`OriginalCommitsUnavailable`](crate::error::FFIKernelError::OriginalCommitsUnavailable)
/// when the hint omits required original commits.
///
/// # Safety
///
/// Caller must pass valid snapshot and engine handles, and retain ownership of both handles.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_log_segment_stats(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<FfiLogSegmentStats> {
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        snapshot.log_segment_stats().map(FfiLogSegmentStats::from)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// File-level statistics for a snapshot, sourced from the snapshot's CRC.
///
/// Pass-by-value mirror of the scalar fields of kernel's [`FileStats`]. The variable-length file
/// size histogram is available through [`visit_file_size_histogram`].
#[derive(Debug, PartialEq, Eq)]
#[repr(C)]
pub struct FfiFileStats {
    /// Number of active `Add` file actions in this table version.
    pub num_files: i64,
    /// Total size of the table in bytes (sum of all active `Add` file sizes).
    pub table_size_bytes: i64,
}

impl From<FileStats> for FfiFileStats {
    fn from(stats: FileStats) -> Self {
        Self {
            num_files: stats.num_files(),
            table_size_bytes: stats.table_size_bytes(),
        }
    }
}

/// Get the file-level statistics ([`FfiFileStats`]) for this snapshot from its CRC.
///
/// Returns [`OptionalValue::None`] when no CRC is resolved at this version (none on disk, a read
/// failure, or the nearest on-disk CRC is stale), or its CRC does not carry complete file stats.
/// Performs no I/O.
///
/// # Safety
///
/// Caller is responsible for passing a valid snapshot handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_file_stats(
    snapshot: Handle<SharedSnapshot>,
) -> OptionalValue<FfiFileStats> {
    let snapshot = unsafe { snapshot.as_ref() };
    snapshot
        .get_file_stats_if_present()
        .map(FfiFileStats::from)
        .into()
}

/// Callback invoked by [`visit_file_size_histogram`] when the snapshot's file stats include a
/// file size histogram.
///
/// The three slices have equal lengths. Each index describes one histogram bin: the boundary is
/// inclusive, and the next boundary is exclusive; the last bin has no upper bound. Every slice is
/// valid only for the duration of this callback and must be copied before the callback returns if
/// the values need to be retained.
pub type FileSizeHistogramVisitor = extern "C" fn(
    engine_context: NullableCvoid,
    sorted_bin_boundaries: KernelI64Slice,
    file_counts: KernelI64Slice,
    total_bytes: KernelI64Slice,
);

/// Visit the file size histogram in this snapshot's CRC.
///
/// Invokes `visitor` once and returns `Some(num_bins)` when complete file stats and a histogram are
/// present. Returns `None` without invoking `visitor` when the snapshot has no current CRC, the
/// CRC's file stats are incomplete, or its complete file stats omit the optional histogram. This
/// function performs no I/O.
///
/// # Safety
///
/// Caller is responsible for passing a valid snapshot handle, an `engine_context` value suitable
/// for the visitor (which may be null), and a valid `visitor` function pointer. The visitor must
/// not retain the passed slices.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_file_size_histogram(
    snapshot: Handle<SharedSnapshot>,
    engine_context: NullableCvoid,
    visitor: FileSizeHistogramVisitor,
) -> OptionalValue<usize> {
    let snapshot = unsafe { snapshot.as_ref() };
    let Some(file_stats) = snapshot.get_file_stats_if_present() else {
        return OptionalValue::None;
    };
    let Some(histogram) = file_stats.file_size_histogram() else {
        return OptionalValue::None;
    };

    let sorted_bin_boundaries =
        unsafe { KernelI64Slice::new_unsafe(histogram.sorted_bin_boundaries()) };
    let file_counts = unsafe { KernelI64Slice::new_unsafe(histogram.file_counts()) };
    let total_bytes = unsafe { KernelI64Slice::new_unsafe(histogram.total_bytes()) };
    let num_bins = histogram.sorted_bin_boundaries().len();
    visitor(
        engine_context,
        sorted_bin_boundaries,
        file_counts,
        total_bytes,
    );
    OptionalValue::Some(num_bins)
}

/// Selects which commit type to return for the history_manager query. FFI-safe mirror of
/// [`HistoryCommitType`].
#[repr(C)]
pub enum FfiHistoryCommitType {
    /// Maps to [`HistoryCommitType::Published`].
    Published = 0,
    /// Maps to [`HistoryCommitType::Recreatable`].
    Recreatable = 1,
}

impl From<FfiHistoryCommitType> for HistoryCommitType {
    fn from(commit_type: FfiHistoryCommitType) -> Self {
        match commit_type {
            FfiHistoryCommitType::Published => Self::Published,
            FfiHistoryCommitType::Recreatable => Self::Recreatable,
        }
    }
}

/// Get the earliest commit version available in the table's `_delta_log/` directory.
///
/// # Parameters
/// - `engine`: engine handle used to list the log directory.
/// - `log_root`: URL of the table's `_delta_log/` directory (must end with `/`).
/// - `earliest_ratified_commit_version`: for catalog-managed tables, the earliest version the
///   catalog has ratified a commit at; pass `OptionalValue::None` for filesystem-only tables.
/// - `commit_type`: selects the query. [`FfiHistoryCommitType::Published`] returns the earliest
///   commit; [`FfiHistoryCommitType::Recreatable`] returns the earliest fully reconstructable
///   version.
///
/// # Safety
///
/// Caller is responsible for passing a valid `log_root` string slice and a valid engine handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_earliest_commit(
    engine: Handle<SharedExternEngine>,
    log_root: KernelStringSlice,
    earliest_ratified_commit_version: OptionalValue<Version>,
    commit_type: FfiHistoryCommitType,
) -> ExternResult<Version> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let log_root = unsafe { unwrap_and_parse_path_as_url(log_root) };
        get_earliest_commit_impl(
            engine_ref,
            log_root,
            earliest_ratified_commit_version,
            commit_type,
        )
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

fn get_earliest_commit_impl(
    extern_engine: &dyn ExternEngine,
    log_root: KernelResult<Url>,
    earliest_ratified_commit_version: OptionalValue<Version>,
    commit_type: FfiHistoryCommitType,
) -> delta_kernel::Result<Version> {
    kernel_get_earliest_commit(
        extern_engine.engine().as_ref(),
        &log_root?,
        earliest_ratified_commit_version.into(),
        commit_type.into(),
    )
}

/// A commit located by a timestamp query: a commit version paired with its timestamp. FFI-safe
/// mirror of [`CommitAt`].
#[repr(C)]
pub struct FfiCommitAt {
    /// The commit version.
    pub version: Version,
    /// Timestamp (milliseconds since the Unix epoch) associated with this commit. This is the
    /// commit's in-commit timestamp (ICT) when ICT is enabled, otherwise the commit's file
    /// modification time.
    pub timestamp: i64,
}

impl From<CommitAt> for FfiCommitAt {
    fn from(commit: CommitAt) -> Self {
        Self {
            version: commit.version,
            timestamp: commit.timestamp,
        }
    }
}

/// Get the latest commit (version and timestamp) within `snapshot`'s version range with a
/// timestamp at or before `timestamp` (milliseconds since the Unix epoch). `commit_type` selects
/// whether to return any version present in the log ([`FfiHistoryCommitType::Published`]) or only a
/// version whose table can be fully reconstructed ([`FfiHistoryCommitType::Recreatable`]).
///
/// Returns an error if no version exists at or before `timestamp`,
/// or when there is an error resolving the commit based on the [`FfiHistoryCommitType`].
///
/// # Safety
///
/// Caller is responsible for passing a valid snapshot handle and a valid engine handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn latest_version_as_of(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    timestamp: i64,
    commit_type: FfiHistoryCommitType,
) -> ExternResult<FfiCommitAt> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        kernel_latest_version_as_of(
            snapshot,
            engine_ref.engine().as_ref(),
            timestamp,
            commit_type.into(),
        )
        .map(FfiCommitAt::from)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Get the first commit (version and timestamp) within `snapshot`'s version range with a
/// timestamp at or after `timestamp` (milliseconds since the Unix epoch). `commit_type` selects
/// whether to return any version present in the log ([`FfiHistoryCommitType::Published`]) or only a
/// version whose table can be fully reconstructed ([`FfiHistoryCommitType::Recreatable`]).
///
/// Returns an error if no version exists at or after `timestamp`,
/// or when there is an error resolving the commit based on the [`FfiHistoryCommitType`].
///
/// # Safety
///
/// Caller is responsible for passing a valid snapshot handle and a valid engine handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn first_version_after(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    timestamp: i64,
    commit_type: FfiHistoryCommitType,
) -> ExternResult<FfiCommitAt> {
    let engine_ref = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        kernel_first_version_after(
            snapshot,
            engine_ref.engine().as_ref(),
            timestamp,
            commit_type.into(),
        )
        .map(FfiCommitAt::from)
    });
    unsafe { result.into_extern_result(&engine_ref) }
}

/// Get the logical schema of the specified snapshot
///
/// # Safety
///
/// Caller is responsible for passing a valid snapshot handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn logical_schema(snapshot: Handle<SharedSnapshot>) -> Handle<SharedSchema> {
    let snapshot = unsafe { snapshot.as_ref() };
    snapshot.schema().into()
}

/// Returns the full table physical schema, including `VOID` fields and partition columns that are
/// not stored in data files. Use a bound write context's physical write schema when shaping a
/// Parquet file.
/// The caller owns the returned schema and must release it with [`free_schema`].
///
/// # Safety
/// The snapshot handle is borrowed and must be valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_physical_schema(
    snapshot: Handle<SharedSnapshot>,
) -> Handle<SharedSchema> {
    let snapshot = unsafe { snapshot.as_ref() };
    snapshot.table_configuration().physical_schema().into()
}

/// Free a schema
///
/// # Safety
/// Engine is responsible for providing a valid schema handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_schema(schema: Handle<SharedSchema>) {
    unsafe { schema.drop_handle() }
}

/// Get the resolved root of the table. This should be used in any future calls that require
/// constructing a path
///
/// # Safety
///
/// Caller is responsible for passing a valid snapshot handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_table_root(
    snapshot: Handle<SharedSnapshot>,
    allocate_fn: AllocateStringFn,
) -> NullableCvoid {
    let snapshot = unsafe { snapshot.as_ref() };
    let table_root = snapshot.table_root().to_string();
    allocate_fn(kernel_string_slice!(table_root))
}

/// Get a count of the number of partition columns for this snapshot
///
/// # Safety
/// Caller is responsible for passing a valid snapshot handle
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_partition_column_count(snapshot: Handle<SharedSnapshot>) -> usize {
    let snapshot = unsafe { snapshot.as_ref() };
    snapshot
        .table_configuration()
        .logical_partition_columns()
        .len()
}

/// Get an iterator of the list of partition columns for this snapshot.
///
/// # Safety
/// Caller is responsible for passing a valid snapshot handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_partition_columns(
    snapshot: Handle<SharedSnapshot>,
) -> Handle<StringSliceIterator> {
    let snapshot = unsafe { snapshot.as_ref() };
    // NOTE: Clippy doesn't like it, but we need to_vec+into_iter to decouple lifetimes
    let partition_columns = snapshot
        .table_configuration()
        .logical_partition_columns()
        .to_vec();
    let iter: Box<StringIter> = Box::new(partition_columns.into_iter());
    iter.into()
}

// === Protocol handle FFI ===

/// Get the protocol for this snapshot. The returned handle must be freed with [`free_protocol`].
///
/// # Safety
/// Caller is responsible for providing a valid snapshot handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_get_protocol(
    snapshot: Handle<SharedSnapshot>,
) -> Handle<SharedProtocol> {
    let snapshot = unsafe { snapshot.as_ref() };
    Arc::new(snapshot.table_configuration().protocol().clone()).into()
}

/// Free a protocol handle obtained from [`snapshot_get_protocol`].
///
/// # Safety
/// Caller is responsible for providing a valid, non-freed protocol handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_protocol(protocol: Handle<SharedProtocol>) {
    unsafe { protocol.drop_handle() }
}

/// Visit all fields of the protocol in a single FFI call. The caller provides:
/// - `visit_versions`: called once with `(context, min_reader_version, min_writer_version)`
/// - `visit_feature`: called once per feature with `(context, is_reader, feature_name)`.
///   `is_reader` is `true` for reader features, `false` for writer features. If the protocol uses
///   legacy versioning (no explicit feature lists), the `visit_feature` callback will not fire.
///
/// # Safety
/// Caller is responsible for providing a valid protocol handle, a valid `context` pointer, and
/// valid function pointers for `visit_versions` and `visit_feature`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_protocol(
    protocol: Handle<SharedProtocol>,
    context: NullableCvoid,
    visit_versions: extern "C" fn(context: NullableCvoid, min_reader: i32, min_writer: i32),
    visit_feature: extern "C" fn(
        context: NullableCvoid,
        is_reader: bool,
        feature: KernelStringSlice,
    ),
) {
    let protocol = unsafe { protocol.as_ref() };
    visit_versions(
        context,
        protocol.min_reader_version(),
        protocol.min_writer_version(),
    );
    if let Some(features) = protocol.reader_features() {
        for f in features {
            let name = f.as_ref();
            visit_feature(context, true, kernel_string_slice!(name));
        }
    }
    if let Some(features) = protocol.writer_features() {
        for f in features {
            let name = f.as_ref();
            visit_feature(context, false, kernel_string_slice!(name));
        }
    }
}

// === Metadata FFI ===

/// Visits the snapshot's complete metadata action without engine I/O.
///
/// Borrows `snapshot` and invokes `visitor` once with `context` and a borrowed metadata view.
/// The view and all nested pointers are valid only until the callback returns. Callers must copy
/// any values they retain. The original schema JSON is preserved without reserialization.
///
/// # Safety
///
/// `snapshot` must be a valid, live handle for the duration of the call. `visitor` must not unwind
/// or invalidate the snapshot. Any non-null `context` must satisfy the visitor's requirements.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_visit_metadata(
    snapshot: Handle<SharedSnapshot>,
    context: NullableCvoid,
    visitor: extern "C" fn(NullableCvoid, *const delta_types::FfiMetadata),
) {
    let snapshot = unsafe { snapshot.as_ref() };
    let backing = delta_types::MetadataBacking::new(snapshot.table_configuration().metadata());
    visitor(context, &backing.as_ffi());
}

// === Snapshot-level computed property FFI ===

type StringIter = dyn Iterator<Item = String> + Send;

#[handle_descriptor(target=StringIter, mutable=true, sized=false)]
pub struct StringSliceIterator;

/// # Safety
///
/// The iterator must be valid (returned by [`scan_metadata_iter_init`]) and not yet freed by
/// [`free_scan_metadata_iter`]. The visitor function pointer must be non-null.
///
/// [`scan_metadata_iter_init`]: crate::scan::scan_metadata_iter_init
/// [`free_scan_metadata_iter`]: crate::scan::free_scan_metadata_iter
#[unsafe(no_mangle)]
pub unsafe extern "C" fn string_slice_next(
    data: Handle<StringSliceIterator>,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(engine_context: NullableCvoid, slice: KernelStringSlice),
) -> bool {
    string_slice_next_impl(data, engine_context, engine_visitor)
}

fn string_slice_next_impl(
    mut data: Handle<StringSliceIterator>,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(engine_context: NullableCvoid, slice: KernelStringSlice),
) -> bool {
    let data = unsafe { data.as_mut() };
    if let Some(data) = data.next() {
        (engine_visitor)(engine_context, kernel_string_slice!(data));
        true
    } else {
        false
    }
}

/// # Safety
///
/// Caller is responsible for (at most once) passing a valid pointer to a [`StringSliceIterator`]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_string_slice_data(data: Handle<StringSliceIterator>) {
    unsafe { data.drop_handle() }
}

/// A set that can identify its contents by address
pub struct ReferenceSet<T> {
    map: std::collections::HashMap<usize, T>,
    next_id: usize,
}

impl<T> ReferenceSet<T> {
    /// Creates a new empty set.
    pub fn new() -> Self {
        Default::default()
    }

    /// Inserts a new value into the set, returning an identifier for the value that can be used
    /// later to take() from the set.
    pub fn insert(&mut self, value: T) -> usize {
        let id = self.next_id;
        self.next_id += 1;
        self.map.insert(id, value);
        id
    }

    /// Attempts to remove a value from the set, if present.
    pub fn take(&mut self, i: usize) -> Option<T> {
        self.map.remove(&i)
    }

    /// True if the set contains an object whose address matches the pointer.
    pub fn contains(&self, id: usize) -> bool {
        self.map.contains_key(&id)
    }

    /// The current size of the set.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

impl<T> Default for ReferenceSet<T> {
    fn default() -> Self {
        Self {
            map: Default::default(),
            // NOTE: 0 is interpreted as None
            next_id: 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ptr::NonNull;

    use delta_kernel::actions::Metadata;
    use delta_kernel::committer::FileSystemCommitter;
    use delta_kernel::metrics::{ChecksumWriteResolutionMode, MetricEvent};
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::object_store::path::Path;
    use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt as _};
    use delta_kernel::schema::schema_ref;
    use delta_kernel::transaction::UpdateTableOperation;
    use delta_kernel::transaction::create_table::create_table as create_kernel_table;
    use delta_kernel_default_engine::DefaultEngineBuilder;
    use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
    use rstest::rstest;
    use serde_json::Value;
    use test_utils::table_builder::{LogState, TestTableBuilder};
    use test_utils::{
        CapturingReporter, METADATA, METADATA_WITH_FEATURES, METADATA_WITH_TABLE_PROPERTIES,
        TEST_ICT_ENABLEMENT_TIMESTAMP, TestAction, actions_to_string,
        actions_to_string_catalog_managed, actions_to_string_partitioned,
        actions_to_string_with_metadata, add_commit, add_staged_commit,
        assert_result_error_with_message, create_table,
    };
    use url::Url;

    use super::*;
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, allocate_str, assert_extern_result_delta_error,
        assert_extern_result_error_contains, assert_extern_result_error_with_message,
        build_snapshot, engine_handle_for_store, install_thread_local_metrics_reporter,
        ok_or_panic, recover_string, setup_snapshot,
    };

    unsafe extern "C" fn allocate_null_err(
        _: *mut std::ffi::c_void,
        _: *const crate::error::allocation::KernelErrorInfo,
    ) -> *mut std::ffi::c_void {
        std::ptr::null_mut()
    }

    #[derive(Default)]
    struct CollectedFileSizeHistogram {
        visitor_called: bool,
        sorted_bin_boundaries: Vec<i64>,
        file_counts: Vec<i64>,
        total_bytes: Vec<i64>,
    }

    extern "C" fn collect_file_size_histogram(
        engine_context: NullableCvoid,
        sorted_bin_boundaries: KernelI64Slice,
        file_counts: KernelI64Slice,
        total_bytes: KernelI64Slice,
    ) {
        let Some(engine_context) = engine_context else {
            return;
        };
        let collected = unsafe { engine_context.cast::<CollectedFileSizeHistogram>().as_mut() };
        collected.visitor_called = true;
        collected.sorted_bin_boundaries = unsafe { sorted_bin_boundaries.as_ref() }.to_vec();
        collected.file_counts = unsafe { file_counts.as_ref() }.to_vec();
        collected.total_bytes = unsafe { total_bytes.as_ref() }.to_vec();
    }

    #[test]
    fn string_slice() {
        let s = "foo";
        let _ = kernel_string_slice!(s);
    }

    #[test]
    fn ffi_slice_pointer_length_contract() {
        let values = [3, 5];
        let null_empty = FfiSlice::<i32>::empty();
        let nonnull_empty = FfiSlice {
            ptr: values.as_ptr(),
            len: 0,
        };
        let nonnull_nonempty = FfiSlice {
            ptr: values.as_ptr(),
            len: values.len(),
        };
        let null_nonempty = FfiSlice::<i32> {
            ptr: std::ptr::null(),
            len: 1,
        };

        assert!(unsafe { null_empty.try_as_slice() }.unwrap().is_empty());
        assert!(unsafe { nonnull_empty.try_as_slice() }.unwrap().is_empty());
        assert_eq!(unsafe { nonnull_nonempty.try_as_slice() }.unwrap(), &values);
        assert_result_error_with_message(
            unsafe { null_nonempty.try_as_slice() },
            "slice pointer is null with length 1",
        );
    }

    #[test]
    fn kernel_bytes_slice_pointer_length_contract() {
        let null_empty = KernelBytesSlice {
            ptr: std::ptr::null(),
            len: 0,
        };
        let null_nonempty = KernelBytesSlice {
            ptr: std::ptr::null(),
            len: 4,
        };

        assert!(unsafe { null_empty.try_as_slice() }.unwrap().is_empty());
        assert!(matches!(
            unsafe { null_nonempty.try_as_slice() },
            Err(delta_kernel::KernelError::Generic(_))
        ));
    }

    #[test]
    fn log_path_array_empty_constructs_empty_slice() {
        let empty = log_path::LogPathArray::empty();

        assert!(unsafe { empty.log_paths() }.unwrap().is_empty());
    }

    #[test]
    fn snapshot_builder_log_tail_rejects_null_nonempty_pointer() {
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(Arc::new(InMemory::new())).build()),
            TEST_ERROR_ALLOCATORS,
        );
        let table_root = "memory:///test_table/";
        let builder = unsafe {
            ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ))
        };
        let log_tail = log_path::LogPathArray {
            ptr: std::ptr::null(),
            len: 1,
        };

        unsafe {
            assert_extern_result_error_with_message(
                snapshot_builder_with_log_tail(builder, log_tail),
                FFIKernelError::GenericError,
                Some("Generic delta kernel error: slice pointer is null with length 1"),
            );
            free_engine(engine);
        }
    }

    #[test]
    fn bool_slice() {
        let bools = vec![true, false, true];
        let bool_slice = KernelBoolSlice::from(bools);
        unsafe {
            free_bool_slice(bool_slice);
        }
    }

    /// Create an in-memory table with a single version-0 metadata commit, returning the storage,
    /// engine handle, and a snapshot at version 0. The caller is responsible for freeing the
    /// engine and snapshot handles.
    async fn make_engine_and_v0_snapshot(
        path: &str,
    ) -> KernelResult<(
        Arc<InMemory>,
        Handle<SharedExternEngine>,
        Handle<SharedSnapshot>,
    )> {
        let storage = Arc::new(InMemory::new());
        add_commit(
            path,
            storage.as_ref(),
            0,
            actions_to_string(vec![TestAction::Metadata]),
        )
        .await?;
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(storage.clone()).build()),
            TEST_ERROR_ALLOCATORS,
        );
        let snap = unsafe { build_snapshot(kernel_string_slice!(path), engine.shallow_copy()) };
        Ok((storage, engine, snap))
    }

    /// Like [`make_engine_and_v0_snapshot`] but creates a catalog-managed table. The returned
    /// snapshot is built with `max_catalog_version = 0`.
    async fn make_catalog_managed_engine_and_v0_snapshot(
        path: &str,
    ) -> KernelResult<(
        Arc<InMemory>,
        Handle<SharedExternEngine>,
        Handle<SharedSnapshot>,
    )> {
        let storage = Arc::new(InMemory::new());
        add_commit(
            path,
            storage.as_ref(),
            0,
            actions_to_string_catalog_managed(vec![TestAction::Metadata]),
        )
        .await?;
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(storage.clone()).build()),
            TEST_ERROR_ALLOCATORS,
        );
        let snap = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(path),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_max_catalog_version(ptr, 0);
            ok_or_panic(snapshot_builder_build(ptr))
        };
        Ok((storage, engine, snap))
    }

    /// Build a snapshot with version, log tail, and optional max catalog version via the FFI
    /// builder API. Returns the raw `ExternResult` so callers can test error cases.
    unsafe fn snapshot_at_version_with_log_tail(
        path: KernelStringSlice,
        engine: Handle<SharedExternEngine>,
        version: Version,
        log_tail: log_path::LogPathArray,
        max_catalog_version: Option<Version>,
    ) -> ExternResult<Handle<SharedSnapshot>> {
        unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(path, engine));
            let ptr = snapshot_builder_with_version(ptr, version);
            let ptr = ok_or_panic(snapshot_builder_with_log_tail(ptr, log_tail));
            let ptr = if let Some(mcv) = max_catalog_version {
                snapshot_builder_with_max_catalog_version(ptr, mcv)
            } else {
                ptr
            };
            snapshot_builder_build(ptr)
        }
    }

    pub(crate) fn get_default_engine(path: &str) -> Handle<SharedExternEngine> {
        let path = kernel_string_slice!(path);
        let builder = unsafe { ok_or_panic(get_engine_builder(path, &TEST_ERROR_ALLOCATORS)) };
        unsafe { ok_or_panic(builder_build(builder)) }
    }

    #[test]
    fn engine_builder() {
        let engine = get_default_engine("memory:///doesntmatter/foo");
        unsafe {
            free_engine(engine);
        }
    }

    #[test]
    fn free_engine_builder_drops_unbuilt_builder() {
        let path = "memory:///doesntmatter/foo";
        unsafe {
            let builder = ok_or_panic(get_engine_builder(
                kernel_string_slice!(path),
                &TEST_ERROR_ALLOCATORS,
            ));
            free_engine_builder(builder);
        }
    }

    #[test]
    fn engine_builder_with_option_returns_builder() {
        let path = "memory:///doesntmatter/foo";
        let key = "custom-option";
        let value = "value";
        unsafe {
            let builder = ok_or_panic(get_engine_builder(
                kernel_string_slice!(path),
                &TEST_ERROR_ALLOCATORS,
            ));
            let builder = ok_or_panic(builder_with_option(
                builder,
                kernel_string_slice!(key),
                kernel_string_slice!(value),
            ));
            assert_eq!(
                builder.as_ref().options.get(key).map(String::as_str),
                Some(value)
            );
            free_engine_builder(builder);
        }
    }

    #[test]
    fn engine_builder_with_option_invalid_utf8_consumes_builder() {
        let path = "memory:///doesntmatter/foo";
        let value = "value";
        let invalid_utf8 = [0xff];
        let invalid_key = KernelStringSlice {
            ptr: invalid_utf8.as_ptr().cast(),
            len: invalid_utf8.len(),
        };
        unsafe {
            let builder = ok_or_panic(get_engine_builder(
                kernel_string_slice!(path),
                &TEST_ERROR_ALLOCATORS,
            ));
            assert_extern_result_error_with_message(
                builder_with_option(builder, invalid_key, kernel_string_slice!(value)),
                FFIKernelError::Utf8Error,
                None,
            );
        }
        // No builder cleanup: the call consumes it on error, which Miri's leak check verifies.
    }

    #[test]
    fn builder_build_error_consumes_builder() {
        let path = "unsupported-scheme:///doesntmatter/foo";
        unsafe {
            let builder = ok_or_panic(get_engine_builder(
                kernel_string_slice!(path),
                &TEST_ERROR_ALLOCATORS,
            ));
            assert_extern_result_error_contains(
                builder_build(builder),
                FFIKernelError::ObjectStoreError,
                "unsupported-scheme",
            );
        }
    }

    #[test]
    fn rest_object_store_error_consumes_builder() {
        let path = "memory:///doesntmatter/foo";
        unsafe {
            let builder = ok_or_panic(get_engine_builder(
                kernel_string_slice!(path),
                &TEST_ERROR_ALLOCATORS,
            ));
            assert_extern_result_error_contains(
                builder_with_rest_object_store(builder, std::ptr::null(), None, None),
                FFIKernelError::GenericError,
                "null CRestEndpointConfig pointer",
            );
        }
    }

    #[tokio::test]
    async fn test_snapshot() -> KernelResult<()> {
        let table_root = "memory:///test_table/";
        let (_, engine, snapshot1) = make_engine_and_v0_snapshot(table_root).await?;

        // Test getting latest snapshot
        let version1 = unsafe { version(snapshot1.shallow_copy()) };
        assert_eq!(version1, 0);

        // Test getting snapshot at version
        let snapshot2 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 0);
            ok_or_panic(snapshot_builder_build(ptr))
        };
        let version2 = unsafe { version(snapshot2.shallow_copy()) };
        assert_eq!(version2, 0);

        // Test getting non-existent snapshot
        let snapshot_at_non_existent_version = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 1);
            snapshot_builder_build(ptr)
        };
        assert_extern_result_error_with_message(
            snapshot_at_non_existent_version,
            FFIKernelError::MissingVersionError,
            Some("Table version 1 is missing or unavailable for this log operation."),
        );

        let snapshot_table_root_str =
            unsafe { snapshot_table_root(snapshot1.shallow_copy(), allocate_str) };
        assert!(snapshot_table_root_str.is_some());
        let s = recover_string(snapshot_table_root_str.unwrap());
        assert_eq!(&s, table_root);

        unsafe { free_snapshot(snapshot1) }
        unsafe { free_snapshot(snapshot2) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[rstest]
    #[case::default(None, false)]
    #[case::disabled(Some(FfiIncrementalReplay::Disabled), false)]
    #[case::zero_budget(Some(FfiIncrementalReplay::UpToCommits(0)), false)]
    #[case::sufficient_budget(Some(FfiIncrementalReplay::UpToCommits(1)), true)]
    #[case::unlimited(Some(FfiIncrementalReplay::Unlimited), true)]
    fn snapshot_builder_incremental_crc_replay_applies_to_fresh_and_incremental_builds(
        #[case] mode: Option<FfiIncrementalReplay>,
        #[case] expect_file_stats: bool,
        #[values(false, true)] from_existing: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let table = TestTableBuilder::new()
            .with_log_state(LogState::with_latest_version(1).with_crc_at([0]))
            .build()?;
        let table_root = table.table_root();
        let engine = engine_to_handle(Arc::new(table.engine()), TEST_ERROR_ALLOCATORS);

        let snapshot = unsafe {
            let builder = if from_existing {
                let base_builder = ok_or_panic(get_snapshot_builder(
                    kernel_string_slice!(table_root),
                    engine.shallow_copy(),
                ));
                let base_builder = snapshot_builder_with_version(base_builder, 0);
                let base = ok_or_panic(snapshot_builder_build(base_builder));
                let builder = ok_or_panic(get_snapshot_builder_from(
                    base.shallow_copy(),
                    engine.shallow_copy(),
                ));
                free_snapshot(base);
                builder
            } else {
                ok_or_panic(get_snapshot_builder(
                    kernel_string_slice!(table_root),
                    engine.shallow_copy(),
                ))
            };
            let builder = snapshot_builder_with_version(builder, 1);
            let builder = match mode {
                Some(mode) => snapshot_builder_with_incremental_crc_replay(builder, mode),
                None => builder,
            };
            ok_or_panic(snapshot_builder_build(builder))
        };
        let stats = unsafe { snapshot_file_stats(snapshot.shallow_copy()) };
        assert_eq!(stats != OptionalValue::None, expect_file_stats);
        if let OptionalValue::Some(stats) = stats {
            assert_eq!(stats.num_files, 1);
        }

        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[test]
    fn test_snapshot_file_stats_present() -> KernelResult<()> {
        // The crc-full fixture has a CRC at version 0 with complete file stats.
        let table_path = std::fs::canonicalize("../kernel/tests/data/crc-full/")?;
        let table_root = Url::from_directory_path(&table_path)
            .map_err(|()| delta_kernel::KernelError::generic("invalid table path"))?
            .to_string();

        let engine = get_default_engine(&table_root);
        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        assert_eq!(
            unsafe { snapshot_file_stats(snapshot.shallow_copy()) },
            OptionalValue::Some(FfiFileStats {
                num_files: 10,
                table_size_bytes: 5259
            }),
        );

        let mut histogram = CollectedFileSizeHistogram::default();
        let engine_context = Some(NonNull::from(&mut histogram).cast());
        assert_eq!(
            unsafe {
                visit_file_size_histogram(
                    snapshot.shallow_copy(),
                    engine_context,
                    collect_file_size_histogram,
                )
            },
            OptionalValue::Some(95),
        );
        assert!(histogram.visitor_called);
        assert_eq!(histogram.sorted_bin_boundaries.len(), 95);
        assert_eq!(histogram.file_counts.len(), 95);
        assert_eq!(histogram.total_bytes.len(), 95);
        assert_eq!(&histogram.sorted_bin_boundaries[..3], &[0, 8192, 16384]);
        assert_eq!(histogram.file_counts.iter().sum::<i64>(), 10);
        assert_eq!(histogram.total_bytes.iter().sum::<i64>(), 5259);

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[test]
    fn test_snapshot_row_tracking_high_water_mark_present() -> KernelResult<()> {
        let table_path = std::fs::canonicalize("../kernel/tests/data/crc-full/")?;
        let table_root = Url::from_directory_path(&table_path)
            .map_err(|()| delta_kernel::KernelError::generic("invalid table path"))?
            .to_string();

        let engine = get_default_engine(&table_root);
        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        assert_eq!(
            unsafe {
                ok_or_panic(snapshot_row_tracking_high_water_mark(
                    snapshot.shallow_copy(),
                    engine.shallow_copy(),
                ))
            },
            OptionalValue::Some(9),
        );

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_snapshot_row_tracking_high_water_mark_absent() -> KernelResult<()> {
        let table_root = "memory:///test_row_tracking_high_water_mark_absent/";
        let (_storage, engine, snapshot) = make_engine_and_v0_snapshot(table_root).await?;

        assert_eq!(
            unsafe {
                ok_or_panic(snapshot_row_tracking_high_water_mark(
                    snapshot.shallow_copy(),
                    engine.shallow_copy(),
                ))
            },
            OptionalValue::None,
        );

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_snapshot_file_stats_absent_without_crc() -> KernelResult<()> {
        // A metadata-only table has no CRC, so file stats are absent.
        let table_root = "memory:///test_file_stats_no_crc/";
        let (_storage, engine, snapshot) = make_engine_and_v0_snapshot(table_root).await?;

        assert_eq!(
            unsafe { snapshot_file_stats(snapshot.shallow_copy()) },
            OptionalValue::None
        );

        let mut histogram = CollectedFileSizeHistogram::default();
        let engine_context = Some(NonNull::from(&mut histogram).cast());
        assert_eq!(
            unsafe {
                visit_file_size_histogram(
                    snapshot.shallow_copy(),
                    engine_context,
                    collect_file_size_histogram,
                )
            },
            OptionalValue::None,
        );
        assert!(!histogram.visitor_called);
        assert!(histogram.sorted_bin_boundaries.is_empty());

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    enum EarliestCommitTableSetupScenario {
        FilesystemV0Commit,
        CatalogManagedV0Commit,
        FilesystemV4CheckpointWithEarliestCommitAtV2,
        NoCommits,
    }

    async fn setup_earliest_commit_table(
        setup: &EarliestCommitTableSetupScenario,
        table_root: &str,
    ) -> Handle<SharedExternEngine> {
        match setup {
            EarliestCommitTableSetupScenario::FilesystemV0Commit => {
                let (_, engine, snapshot) = make_engine_and_v0_snapshot(table_root).await.unwrap();
                unsafe { free_snapshot(snapshot) };
                engine
            }
            EarliestCommitTableSetupScenario::CatalogManagedV0Commit => {
                let (_, engine, snapshot) = make_catalog_managed_engine_and_v0_snapshot(table_root)
                    .await
                    .unwrap();
                unsafe { free_snapshot(snapshot) };
                engine
            }
            EarliestCommitTableSetupScenario::FilesystemV4CheckpointWithEarliestCommitAtV2 => {
                let storage = Arc::new(InMemory::new());
                for version in 2..=4 {
                    add_commit(
                        table_root,
                        storage.as_ref(),
                        version,
                        actions_to_string(vec![TestAction::Metadata]),
                    )
                    .await
                    .unwrap();
                }
                let checkpoint_version = 4;
                let checkpoint =
                    format!("_delta_log/{:020}.checkpoint.parquet", checkpoint_version);
                let table_url = Url::parse(table_root).unwrap();
                let checkpoint_path =
                    Path::from_url_path(table_url.join(&checkpoint).unwrap().path()).unwrap();
                storage
                    .put(&checkpoint_path, "x".to_string().into())
                    .await
                    .unwrap();
                engine_to_handle(
                    Arc::new(DefaultEngineBuilder::new(storage).build()),
                    TEST_ERROR_ALLOCATORS,
                )
            }
            EarliestCommitTableSetupScenario::NoCommits => get_default_engine(table_root),
        }
    }

    enum EarliestCommitError {
        Kernel(FFIKernelError),
        PathDoesNotExist,
    }

    #[rstest]
    #[case::fs_published(
        EarliestCommitTableSetupScenario::FilesystemV0Commit,
        OptionalValue::None,
        FfiHistoryCommitType::Published,
        Ok(0)
    )]
    #[case::fs_recreatable(
        EarliestCommitTableSetupScenario::FilesystemV0Commit,
        OptionalValue::None,
        FfiHistoryCommitType::Recreatable,
        Ok(0)
    )]
    #[case::cm_ratified_zero(
        EarliestCommitTableSetupScenario::CatalogManagedV0Commit,
        OptionalValue::Some(0),
        FfiHistoryCommitType::Published,
        Ok(0)
    )]
    #[case::cm_with_empty_delta_log(
        EarliestCommitTableSetupScenario::NoCommits,
        OptionalValue::Some(0),
        FfiHistoryCommitType::Published,
        Err(EarliestCommitError::Kernel(FFIKernelError::GenericError))
    )]
    #[case::empty_log_errors(
        EarliestCommitTableSetupScenario::NoCommits,
        OptionalValue::None,
        FfiHistoryCommitType::Published,
        Err(EarliestCommitError::PathDoesNotExist)
    )]
    #[case::empty_log_recreatable_errors(
        EarliestCommitTableSetupScenario::NoCommits,
        OptionalValue::None,
        FfiHistoryCommitType::Recreatable,
        Err(EarliestCommitError::PathDoesNotExist)
    )]
    #[case::checkpoint_published(
        EarliestCommitTableSetupScenario::FilesystemV4CheckpointWithEarliestCommitAtV2,
        OptionalValue::None,
        FfiHistoryCommitType::Published,
        Ok(2)
    )]
    #[case::checkpoint_recreatable(
        EarliestCommitTableSetupScenario::FilesystemV4CheckpointWithEarliestCommitAtV2,
        OptionalValue::None,
        FfiHistoryCommitType::Recreatable,
        Ok(4)
    )]
    #[tokio::test]
    async fn test_get_earliest_commit_cases(
        #[case] setup: EarliestCommitTableSetupScenario,
        #[case] earliest_ratified: OptionalValue<Version>,
        #[case] commit_type: FfiHistoryCommitType,
        #[case] expected: KernelResult<Version, EarliestCommitError>,
    ) -> KernelResult<()> {
        let table_root = "memory:///earliest_commit/";
        let log_root = "memory:///earliest_commit/_delta_log/";
        let engine = setup_earliest_commit_table(&setup, table_root).await;

        let result = unsafe {
            get_earliest_commit(
                engine.shallow_copy(),
                kernel_string_slice!(log_root),
                earliest_ratified,
                commit_type,
            )
        };

        match expected {
            Ok(version) => assert_eq!(ok_or_panic(result), version),
            Err(EarliestCommitError::Kernel(kind)) => {
                assert_extern_result_error_with_message(result, kind, None)
            }
            Err(EarliestCommitError::PathDoesNotExist) => assert_extern_result_delta_error(
                result,
                "DELTA_PATH_DOES_NOT_EXIST",
                &format!("{log_root} doesn't exist, or is not a Delta table."),
            ),
        }

        unsafe { free_engine(engine) }
        Ok(())
    }

    // TODO: (PR #2307) will introduce a helper function for setting up storage, engine.
    // The test will need to refactor to use the helper function.
    #[tokio::test]
    async fn test_snapshot_timestamp_no_ict() -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///test_table/";
        add_commit(
            table_root,
            storage.as_ref(),
            0,
            actions_to_string(vec![TestAction::Metadata]),
        )
        .await?;

        let engine = DefaultEngineBuilder::new(storage.clone()).build();
        let engine = engine_to_handle(Arc::new(engine), TEST_ERROR_ALLOCATORS);
        let snap =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        let ts = unsafe {
            ok_or_panic(snapshot_timestamp(
                snap.shallow_copy(),
                engine.shallow_copy(),
            ))
        };
        // ICT is not enabled -- falls back to commit file mtime (written "now").
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let two_days_ms = 2 * 24 * 60 * 60 * 1000_i64;
        assert!(
            (now_ms - two_days_ms..=now_ms).contains(&ts),
            "timestamp {ts} not within 2 days of now {now_ms}"
        );

        unsafe { free_snapshot(snap) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // TODO: (PR #2307) will introduce a helper function for setting up storage, engine.
    // The test will need to refactor to use the helper function.
    #[tokio::test]
    async fn test_snapshot_timestamp_ict_enabled() -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///test_table/";

        // create_table with "inCommitTimestamp" in writer_features sets up:
        //   - protocol v3.7 with writerFeatures=["inCommitTimestamp"]
        //   - metadata config: enableInCommitTimestamps=true, enablement version/timestamp
        //   - commitInfo with inCommitTimestamp=TEST_ICT_ENABLEMENT_TIMESTAMP
        create_table(
            storage.clone(),
            Url::parse(table_root)?,
            schema_ref! {},
            &[],
            true,
            vec![],
            vec!["inCommitTimestamp"],
        )
        .await?;

        let engine = DefaultEngineBuilder::new(storage.clone()).build();
        let engine = engine_to_handle(Arc::new(engine), TEST_ERROR_ALLOCATORS);
        let snap =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        let ts = unsafe {
            ok_or_panic(snapshot_timestamp(
                snap.shallow_copy(),
                engine.shallow_copy(),
            ))
        };
        assert_eq!(ts, TEST_ICT_ENABLEMENT_TIMESTAMP);

        unsafe { free_snapshot(snap) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    type HistoryQueryFn = unsafe extern "C" fn(
        Handle<SharedSnapshot>,
        Handle<SharedExternEngine>,
        i64,
        FfiHistoryCommitType,
    ) -> ExternResult<FfiCommitAt>;

    #[rstest]
    #[case::latest_version_query_at_ict(latest_version_as_of, TEST_ICT_ENABLEMENT_TIMESTAMP, Ok((0, TEST_ICT_ENABLEMENT_TIMESTAMP)))]
    #[case::first_version_after_query_at_ict(first_version_after, TEST_ICT_ENABLEMENT_TIMESTAMP, Ok((0, TEST_ICT_ENABLEMENT_TIMESTAMP)))]
    #[case::latest_version_query_out_of_range(latest_version_as_of, TEST_ICT_ENABLEMENT_TIMESTAMP - 1, Err(FFIKernelError::LogHistoryError))]
    #[case::first_version_after_query_out_of_range(first_version_after, TEST_ICT_ENABLEMENT_TIMESTAMP + 1, Err(FFIKernelError::LogHistoryError))]
    #[tokio::test]
    async fn test_snapshot_version_at_timestamp_cases(
        #[case] query: HistoryQueryFn,
        #[case] timestamp: i64,
        #[case] expected: KernelResult<(Version, i64), FFIKernelError>,
        #[values(FfiHistoryCommitType::Published, FfiHistoryCommitType::Recreatable)]
        commit_type: FfiHistoryCommitType,
    ) -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///test_table/";

        create_table(
            storage.clone(),
            Url::parse(table_root)?,
            schema_ref! {},
            &[],
            true,
            vec![],
            vec!["inCommitTimestamp"],
        )
        .await?;

        let engine = DefaultEngineBuilder::new(storage.clone()).build();
        let engine = engine_to_handle(Arc::new(engine), TEST_ERROR_ALLOCATORS);
        let snap =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        let result = unsafe {
            query(
                snap.shallow_copy(),
                engine.shallow_copy(),
                timestamp,
                commit_type,
            )
        };

        match expected {
            Ok((version, ts)) => {
                let commit = ok_or_panic(result);
                assert_eq!(commit.version, version);
                assert_eq!(commit.timestamp, ts);
            }
            Err(kind) => assert_extern_result_error_with_message(result, kind, None),
        }

        unsafe { free_snapshot(snap) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // V2 protocol + metadata declaring the `v2Checkpoint` reader+writer feature.
    //
    // Two columns (id INT, val STRING), no partitions, no extra table properties. Used by every
    // test below that needs sidecar emission or a V2 checkpoint to succeed.
    const V2_CHECKPOINT_PROTOCOL_AND_METADATA: &str = concat!(
        r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["v2Checkpoint"],"writerFeatures":["v2Checkpoint"]}}"#,
        "\n",
        r#"{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1587968585495}}"#,
    );

    /// Seed a table at version 0 from [`test_utils::METADATA`] (protocol + metadata, plus its
    /// leading `commitInfo` which the checkpoint writer ignores), then append `num_add_actions`
    /// single-add commits at versions 1..=num_add_actions.
    async fn seed_v1_table(
        storage: &DynObjectStore,
        table_root: &str,
        num_add_actions: usize,
    ) -> KernelResult<()> {
        add_commit(
            table_root,
            storage,
            0,
            actions_to_string(vec![TestAction::Metadata]),
        )
        .await?;
        for i in 0..num_add_actions {
            add_commit(
                table_root,
                storage,
                (i + 1) as u64,
                actions_to_string(vec![TestAction::Add(format!("file{i}.parquet"))]),
            )
            .await?;
        }
        Ok(())
    }

    /// Like `seed_v1_table` but uses [`V2_CHECKPOINT_PROTOCOL_AND_METADATA`] so the
    /// table declares the `v2Checkpoint` reader+writer feature.
    async fn seed_v2_table(
        storage: &InMemory,
        table_root: &str,
        num_add_actions: usize,
    ) -> KernelResult<()> {
        add_commit(
            table_root,
            storage,
            0,
            V2_CHECKPOINT_PROTOCOL_AND_METADATA.to_string(),
        )
        .await?;
        for i in 0..num_add_actions {
            add_commit(
                table_root,
                storage,
                (i + 1) as u64,
                actions_to_string_with_metadata(
                    vec![TestAction::Add(format!("file{i}.parquet"))],
                    V2_CHECKPOINT_PROTOCOL_AND_METADATA,
                ),
            )
            .await?;
        }
        Ok(())
    }

    /// Count the entries in a given object_store prefix.
    async fn count_objects_with_prefix(storage: &InMemory, prefix: &str) -> usize {
        let prefix_path = Path::from(prefix);
        storage
            .list_with_delimiter(Some(&prefix_path))
            .await
            .expect("list_with_delimiter should succeed")
            .objects
            .len()
    }

    /// Extract the `Handle<SharedSnapshot>` from the `Written` variant; panics on
    /// `AlreadyExists`. Caller owns the returned handle and must `free_snapshot` it.
    fn unwrap_written(result: FfiCheckpointWriteResult) -> Handle<SharedSnapshot> {
        match result {
            FfiCheckpointWriteResult::Written(snap) => snap,
            FfiCheckpointWriteResult::AlreadyExists(_) => {
                panic!("expected Written, got AlreadyExists")
            }
        }
    }

    /// Common setup for the checkpoint tests: seed an in-memory table (V1 or V2) with
    /// `num_add_actions` single-add commits, then build a `DefaultEngine` and a latest-version
    /// snapshot.
    ///
    /// The engine is wired to a multi-threaded task executor on purpose: `Snapshot::checkpoint`
    /// drives nested `block_on` calls that would deadlock on the default single-threaded
    /// background executor.
    ///
    /// Returns the backing `storage` (for post-checkpoint assertions) plus the owned `engine`
    /// and `snapshot` handles; the caller must `free_snapshot` and `free_engine` them.
    async fn setup_checkpoint_test(
        is_v2: bool,
        num_add_actions: usize,
    ) -> KernelResult<(
        Arc<InMemory>,
        Handle<SharedExternEngine>,
        Handle<SharedSnapshot>,
    )> {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///";
        if is_v2 {
            seed_v2_table(storage.as_ref(), table_root, num_add_actions).await?;
        } else {
            seed_v1_table(storage.as_ref(), table_root, num_add_actions).await?;
        }

        let executor = Arc::new(TokioMultiThreadExecutor::new(
            tokio::runtime::Handle::current(),
        ));
        let engine = engine_to_handle(
            Arc::new(
                DefaultEngineBuilder::new(storage.clone())
                    .with_task_executor(executor)
                    .build(),
            ),
            TEST_ERROR_ALLOCATORS,
        );
        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };
        Ok((storage, engine, snapshot))
    }

    // Checkpoint sidecar shape is driven by (table kind, spec). Each case writes a checkpoint and
    // asserts the resulting `_delta_log/_sidecars/` object count.
    //
    // NOTE: Snapshot::checkpoint requires a multi-threaded tokio task executor to avoid deadlocks.
    #[rstest]
    // non-V2 table, spec = None => kernel auto-picks V1, inline, no sidecars.
    #[case::none_spec_v1(false, 2, None, 0)]
    // V2 table, explicit no-sidecar => V2 manifest with file actions inline.
    #[case::v2_no_sidecar(true, 2, Some(FfiCheckpointSpec::V2NoSidecar), 0)]
    // V2 table, default hint (50k) => 3 actions fit in a single sidecar.
    #[case::v2_default_hint(
        true,
        3,
        Some(FfiCheckpointSpec::V2WithSidecar {
            file_actions_per_sidecar_hint: OptionalValue::None,
        }),
        1
    )]
    // V2 table, hint=2 over 8 actions => ceil(8/2)=4 sidecars.
    #[case::v2_hint_2(
        true,
        8,
        Some(FfiCheckpointSpec::V2WithSidecar {
            file_actions_per_sidecar_hint: OptionalValue::Some(2),
        }),
        4
    )]
    // Skipped under Miri: writes checkpoint parquet (minutes of safe work under the interpreter).
    // Its unsafe (checkpoint_snapshot) is unconditional in `spec`, so the Some(V2WithSidecar) path
    // adds no unsafe over test_checkpoint_snapshot_v2_with_sidecars_zero_hint_returns_error (runs
    // under Miri); the checkpoint/free handles are covered by test_setting_multithread_executor.
    // Sidecar-shape is safe kernel logic. Runs (all cases) under normal cargo test / nextest.
    //
    // DO NOT ADD NEW `unsafe` HERE (unsafe not already run by a Miri test): Miri never runs this
    // test, so unsafe unique to it goes unchecked for undefined behavior. Put it in the anchor.
    #[cfg_attr(
        miri,
        ignore = "writes checkpoint parquet (no unique unsafe); minutes under Miri"
    )]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkpoint_snapshot_sidecar_shape(
        #[case] is_v2: bool,
        #[case] num_add_actions: usize,
        #[case] spec: Option<FfiCheckpointSpec>,
        #[case] expected_sidecars: usize,
    ) -> KernelResult<()> {
        let (storage, engine, snapshot) = setup_checkpoint_test(is_v2, num_add_actions).await?;

        let result = unsafe {
            ok_or_panic(checkpoint_snapshot(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                spec.as_ref(),
            ))
        };
        let written_snap = unwrap_written(result);

        let sidecar_count =
            count_objects_with_prefix(storage.as_ref(), "_delta_log/_sidecars/").await;
        assert_eq!(sidecar_count, expected_sidecars);

        unsafe { free_snapshot(written_snap) }
        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // A zero sidecar hint is invalid: the kernel requires `file_actions_per_sidecar_hint > 0`,
    // surfaced through the FFI as `CheckpointWriteError`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkpoint_snapshot_v2_with_sidecars_zero_hint_returns_error() -> KernelResult<()>
    {
        let (_storage, engine, snapshot) = setup_checkpoint_test(true, 3).await?;

        let spec = FfiCheckpointSpec::V2WithSidecar {
            file_actions_per_sidecar_hint: OptionalValue::Some(0),
        };
        let extern_result = unsafe {
            checkpoint_snapshot(snapshot.shallow_copy(), engine.shallow_copy(), Some(&spec))
        };
        assert_extern_result_error_with_message(
            extern_result,
            FFIKernelError::CheckpointWriteError,
            Some("Error writing checkpoint: file_actions_per_sidecar_hint must be greater than 0"),
        );

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // Checkpoint on V1 table with V2 spec => `FFIKernelError::CheckpointWriteError`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkpoint_snapshot_v2_on_non_v2_table_returns_checkpoint_write_error()
    -> KernelResult<()> {
        let (_storage, engine, snapshot) = setup_checkpoint_test(false, 1).await?;

        let spec = FfiCheckpointSpec::V2NoSidecar;
        let extern_result = unsafe {
            checkpoint_snapshot(snapshot.shallow_copy(), engine.shallow_copy(), Some(&spec))
        };
        assert_extern_result_error_with_message(
            extern_result,
            FFIKernelError::CheckpointWriteError,
            Some(
                "Error writing checkpoint: CheckpointSpec::V2 requires the v2Checkpoint table feature to be supported",
            ),
        );

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // Calling `checkpoint_snapshot` twice on the SAME (stale) input snapshot returns `Written`
    // both times. The `AlreadyExists` short-circuit keys off the snapshot's own log segment
    // (`checkpoint_version == end_version`), which never updates for the original handle, and the
    // parquet writer silently overwrites on disk -- so neither call can observe `AlreadyExists`.
    // Each returned snapshot reports the input version. (The `AlreadyExists` path is covered by
    // `test_checkpoint_snapshot_written_snapshot_is_usable`, which chains the snapshot returned by
    // the first checkpoint.)
    //
    // NOTE: Snapshot::checkpoint requires a multi-threaded tokio task executor to avoid deadlocks.
    // Skipped under Miri: writes checkpoint parquet (minutes under the interpreter). Its unsafe FFI
    // (checkpoint_snapshot, free_snapshot) is covered by test_setting_multithread_executor, and
    // version()/SharedSnapshot::as_ref by test_snapshot. AlreadyExists/overwrite is safe kernel
    // logic. Runs under normal cargo test / nextest.
    // DO NOT ADD NEW `unsafe` HERE (unsafe not already run by a Miri test): Miri never runs this
    // test, so unsafe unique to it goes unchecked for undefined behavior. Put it in the anchor.
    #[cfg_attr(
        miri,
        ignore = "writes checkpoint parquet (no unique unsafe); minutes under Miri"
    )]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkpoint_snapshot_second_call_returns_consistent_snapshot() -> KernelResult<()>
    {
        let (_storage, engine, snapshot) = setup_checkpoint_test(false, 2).await?;
        let input_version = unsafe { version(snapshot.shallow_copy()) };

        // First call on the original snapshot: writes the checkpoint => `Written`.
        let first_snap = unsafe {
            unwrap_written(ok_or_panic(checkpoint_snapshot(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                None,
            )))
        };
        let first_version = unsafe { version(first_snap.shallow_copy()) };
        assert_eq!(first_version, input_version);
        unsafe { free_snapshot(first_snap) };

        // Second call on the same (stale) input snapshot: overwrites => `Written` again.
        let second_snap = unsafe {
            unwrap_written(ok_or_panic(checkpoint_snapshot(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                None,
            )))
        };
        let second_version = unsafe { version(second_snap.shallow_copy()) };
        assert_eq!(second_version, input_version);
        unsafe { free_snapshot(second_snap) };

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // The `Written` snapshot is usable downstream: `version` matches input, and a chained
    // `checkpoint_snapshot` returns `AlreadyExists` (same table version). Also validates the
    // `_delta_log/_last_checkpoint` content (version, numOfAddFiles, size, sizeInBytes), which
    // `test_checkpoint_snapshot_sidecar_shape` doesn't cover.
    // Skipped under Miri: writes checkpoint parquet (minutes under the interpreter). Its unsafe FFI
    // (checkpoint_snapshot, free_snapshot) is covered by test_setting_multithread_executor, and
    // version()/SharedSnapshot::as_ref by test_snapshot. _last_checkpoint content is safe kernel
    // logic. Runs under normal cargo test / nextest.
    // DO NOT ADD NEW `unsafe` HERE (unsafe not already run by a Miri test): Miri never runs this
    // test, so unsafe unique to it goes unchecked for undefined behavior. Put it in the anchor.
    #[cfg_attr(
        miri,
        ignore = "writes checkpoint parquet (no unique unsafe); minutes under Miri"
    )]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_checkpoint_snapshot_written_snapshot_is_usable() -> KernelResult<()> {
        let (storage, engine, snapshot) = setup_checkpoint_test(false, 2).await?;
        let input_version = unsafe { version(snapshot.shallow_copy()) };

        let result = unsafe {
            ok_or_panic(checkpoint_snapshot(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                None,
            ))
        };
        let written_snap = unwrap_written(result);

        // (a) version() on the returned snapshot matches the input version.
        let returned_version = unsafe { version(written_snap.shallow_copy()) };
        assert_eq!(returned_version, input_version);

        // (b) `_last_checkpoint` exists and describes the checkpoint we just wrote.
        let last_checkpoint = storage
            .get(&Path::from("_delta_log/_last_checkpoint"))
            .await?;
        let v: Value = serde_json::from_slice(last_checkpoint.bytes().await?.as_ref())?;
        assert_eq!(v["version"].as_u64(), Some(2));
        // 2 adds at versions 1..=2, no removes => 2 live add files.
        assert_eq!(v["numOfAddFiles"].as_u64(), Some(2));
        // size = 1 protocol + 1 metadata + 2 live adds.
        assert_eq!(v["size"].as_u64(), Some(4));
        // Cross-check the checkpoint parquet file size against `_last_checkpoint.sizeInBytes`.
        let checkpoint_path = Path::from("_delta_log/00000000000000000002.checkpoint.parquet");
        let checkpoint_size = storage.head(&checkpoint_path).await?.size;
        assert_eq!(v["sizeInBytes"].as_u64(), Some(checkpoint_size));

        // (c) chain a second checkpoint_snapshot(returned_snap, engine, None) =>
        // AlreadyExists.
        let chained = unsafe {
            ok_or_panic(checkpoint_snapshot(
                written_snap.shallow_copy(),
                engine.shallow_copy(),
                None,
            ))
        };
        match chained {
            FfiCheckpointWriteResult::AlreadyExists(snap) => unsafe { free_snapshot(snap) },
            FfiCheckpointWriteResult::Written(_) => panic!("expected AlreadyExists"),
        }

        unsafe { free_snapshot(written_snap) }
        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // === snapshot_write_checksum ===

    enum ChecksumWriteTable {
        /// Post-commit snapshot of commits on top of a create-table commit: the CRC is in memory.
        PostCommit,
        /// Commits only, no CRC on disk: the CRC is replayed from the commit history.
        CommitHistory,
    }

    /// Seeds a table at version 0 from [`METADATA`], then commits one add per entry of
    /// `operations` at versions 1.., each with a `commitInfo` naming that operation.
    async fn seed_table_with_add_commits(
        storage: &InMemory,
        table_root: &str,
        operations: &[&str],
    ) -> KernelResult<()> {
        seed_v1_table(storage, table_root, 0).await?;
        for (i, operation) in operations.iter().enumerate() {
            let commit_info = format!(
                r#"{{"commitInfo":{{"timestamp":1587968586154,"operation":"{operation}"}}}}"#
            );
            let add = actions_to_string(vec![TestAction::Add(format!("file{i}.parquet"))]);
            add_commit(
                table_root,
                storage,
                (i + 1) as u64,
                format!("{commit_info}\n{add}"),
            )
            .await?;
        }
        Ok(())
    }

    /// Builds a version-2 table without a CRC file and returns a snapshot at version 2. The
    /// engine handle shares `storage`.
    async fn setup_checksum_write_test(
        table: &ChecksumWriteTable,
        storage: Arc<InMemory>,
    ) -> Result<(Handle<SharedExternEngine>, Handle<SharedSnapshot>), Box<dyn std::error::Error>>
    {
        let table_root = "memory:///";
        let engine: Arc<dyn Engine> = Arc::new(DefaultEngineBuilder::new(storage.clone()).build());
        let snapshot = match table {
            ChecksumWriteTable::PostCommit => {
                let schema = schema_ref! { nullable "id": INTEGER };
                let mut snapshot = create_kernel_table(table_root, schema, "ffi-test", true)
                    .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
                    .commit(engine.as_ref())?
                    .unwrap_post_commit_snapshot();
                for _ in 0..2 {
                    snapshot = snapshot
                        .update_table(UpdateTableOperation::Write, "ffi-test", true)
                        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
                        .commit(engine.as_ref())?
                        .unwrap_post_commit_snapshot();
                }
                snapshot.into()
            }
            ChecksumWriteTable::CommitHistory => {
                seed_table_with_add_commits(storage.as_ref(), table_root, &["WRITE", "WRITE"])
                    .await?;
                let engine = engine_to_handle(engine.clone(), TEST_ERROR_ALLOCATORS);
                let snapshot = unsafe {
                    build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy())
                };
                unsafe { free_engine(engine) };
                snapshot
            }
        };
        Ok((engine_to_handle(engine, TEST_ERROR_ALLOCATORS), snapshot))
    }

    fn checksum_write_modes(reporter: &CapturingReporter) -> Vec<ChecksumWriteResolutionMode> {
        reporter
            .events()
            .into_iter()
            .filter_map(|event| match event {
                MetricEvent::ChecksumWriteSuccess(event) => Some(event.resolution_mode),
                _ => None,
            })
            .collect()
    }

    #[rstest]
    #[case::post_commit(ChecksumWriteTable::PostCommit, ChecksumWriteResolutionMode::Cached)]
    #[case::commit_history(ChecksumWriteTable::CommitHistory, ChecksumWriteResolutionMode::Full)]
    #[tokio::test]
    async fn test_snapshot_write_checksum_writes_once_then_reports_already_exists(
        #[case] table: ChecksumWriteTable,
        #[case] expected_mode: ChecksumWriteResolutionMode,
    ) -> Result<(), Box<dyn std::error::Error>> {
        // GIVEN: a version-2 table with no CRC file, and a snapshot at version 2.
        // Install the reporter first: the write span's parent is the snapshot's span, which must
        // come from the same subscriber.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let storage = Arc::new(InMemory::new());
        let (engine, snapshot) = setup_checksum_write_test(&table, storage.clone()).await?;
        let crc_path = Path::from("_delta_log/00000000000000000002.crc");

        // WHEN: the checksum is written from that snapshot.
        let written = match unsafe {
            ok_or_panic(snapshot_write_checksum(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
            ))
        } {
            FfiChecksumWriteResult::Written(snap) => snap,
            FfiChecksumWriteResult::AlreadyExists(_) => panic!("expected Written"),
        };

        // THEN: the CRC file exists and was resolved by the expected path, and the returned
        // snapshot at the same version carries the table's file stats.
        storage.head(&crc_path).await?;
        assert_eq!(checksum_write_modes(&reporter), [expected_mode]);
        assert_eq!(unsafe { version(written.shallow_copy()) }, 2);
        let OptionalValue::Some(stats) = (unsafe { snapshot_file_stats(written.shallow_copy()) })
        else {
            panic!("expected file stats on the written snapshot");
        };
        let expected_num_files = match table {
            ChecksumWriteTable::PostCommit => 0,
            ChecksumWriteTable::CommitHistory => 2,
        };
        assert_eq!(stats.num_files, expected_num_files);

        // WHEN/THEN: the returned snapshot lists the CRC, and the input snapshot finds it on
        // write; both report AlreadyExists with a usable handle.
        for input in [&written, &snapshot] {
            match unsafe {
                ok_or_panic(snapshot_write_checksum(
                    input.shallow_copy(),
                    engine.shallow_copy(),
                ))
            } {
                FfiChecksumWriteResult::AlreadyExists(snap) => unsafe {
                    assert_eq!(version(snap.shallow_copy()), 2);
                    free_snapshot(snap);
                },
                FfiChecksumWriteResult::Written(_) => panic!("expected AlreadyExists"),
            }
        }

        unsafe { free_snapshot(written) }
        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_snapshot_write_checksum_after_manual_update_returns_unsupported()
    -> KernelResult<()> {
        // GIVEN: a table whose latest commit is a Manual Update, so replay cannot determine the
        // file stats a CRC requires.
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///";
        seed_table_with_add_commits(storage.as_ref(), table_root, &["Manual Update"]).await?;
        let engine = engine_handle_for_store(storage.clone());
        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        // WHEN: the checksum is written.
        let result =
            unsafe { snapshot_write_checksum(snapshot.shallow_copy(), engine.shallow_copy()) };

        // THEN: the call fails with the dedicated error code and writes no CRC file.
        assert_extern_result_error_contains(
            result,
            FFIKernelError::ChecksumWriteUnsupported,
            "unsupported operation \"Manual Update\"",
        );
        assert!(
            storage
                .head(&Path::from("_delta_log/00000000000000000001.crc"))
                .await
                .is_err()
        );

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // Test checkpoint using FFI engine builder APIs with multithreaded executor.
    // NOTE: We made this a sync test to simulate the expected case: C code calling FFI APIs to
    // build engine without existing tokio runtime.
    //
    // Miri anchor for checkpoint FFI: covers the success-path checkpoint_snapshot -> Written
    // handle -> free_snapshot that the skipped checkpoint tests share, and uniquely covers
    // builder_with_multithreaded_executor (no other test calls it). Skipping it drops that
    // coverage under Miri.
    #[cfg(feature = "default-engine-base")]
    #[test]
    fn test_setting_multithread_executor() -> KernelResult<()> {
        use delta_kernel::object_store::local::LocalFileSystem;
        use tempfile::tempdir;

        let tmp_dir = tempdir()?;
        let tmp_path = tmp_dir.path();
        let table_root = tmp_path
            .to_str()
            .ok_or_else(|| delta_kernel::KernelError::generic("Invalid path"))?;
        let storage = Arc::new(LocalFileSystem::new());

        // Use a temporary runtime for async setup, then drop it before the FFI calls so the engine
        // built below drives all async work through its own (FFI-configured) executor.
        {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(seed_v1_table(storage.as_ref(), table_root, 2))?;
        } // runtime dropped here, before FFI calls

        // Build engine using FFI APIs
        let builder = unsafe {
            ok_or_panic(get_engine_builder(
                kernel_string_slice!(table_root),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let builder = unsafe { builder_with_multithreaded_executor(builder, 2, 0) };
        let engine = unsafe { ok_or_panic(builder_build(builder)) };

        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        let did_checkpoint = unsafe {
            match ok_or_panic(checkpoint_snapshot(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                None,
            )) {
                FfiCheckpointWriteResult::Written(snap) => {
                    free_snapshot(snap);
                    true
                }
                FfiCheckpointWriteResult::AlreadyExists(snap) => {
                    free_snapshot(snap);
                    true
                }
            }
        };
        assert!(did_checkpoint);

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    // Miri anchor for get_multithreaded_task_executor, builder_with_task_executor and
    // free_task_executor (no other test calls them).
    #[cfg(feature = "default-engine-base")]
    #[test]
    fn test_engines_share_one_task_executor() -> KernelResult<()> {
        let tmp_dir = tempfile::tempdir()?;
        let table_root = tmp_dir
            .path()
            .to_str()
            .ok_or_else(|| delta_kernel::KernelError::generic("Invalid path"))?;
        {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(seed_v1_table(&LocalFileSystem::new(), table_root, 2))?;
        }

        // GIVEN: one shared executor and two builders attached to it.
        let executor = unsafe {
            ok_or_panic(get_multithreaded_task_executor(
                2,
                0,
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let executor_refs = || Arc::strong_count(&unsafe { executor.clone_as_arc() }) - 1;
        let new_builder = || unsafe {
            ok_or_panic(get_engine_builder(
                kernel_string_slice!(table_root),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let builders = [new_builder(), new_builder()]
            .map(|b| unsafe { builder_with_task_executor(b, executor.shallow_copy()) });
        // THEN: each builder holds one reference to the same executor.
        assert_eq!(executor_refs(), 3);

        // WHEN: a third builder takes the shared executor, then switches to its own runtime.
        let replaced =
            unsafe { builder_with_task_executor(new_builder(), executor.shallow_copy()) };
        let replaced = unsafe { builder_with_multithreaded_executor(replaced, 1, 0) };
        // THEN: the later call replaced the shared executor and dropped its reference.
        assert_eq!(executor_refs(), 3);
        unsafe { free_engine_builder(replaced) };

        // WHEN: engines are built from the two builders.
        let engines = builders.map(|b| unsafe { ok_or_panic(builder_build(b)) });
        // THEN: the engines run on the shared executor and hold references to it.
        assert!(executor_refs() > 3);

        // WHEN: each engine loads a snapshot and is released.
        for engine in engines {
            let snapshot =
                unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };
            unsafe { free_snapshot(snapshot) };
            unsafe { free_engine(engine) };
        }
        // THEN: only the caller's handle is left, so freeing it releases the last reference.
        assert_eq!(executor_refs(), 1);
        unsafe { free_task_executor(executor) };

        // WHEN/THEN: an executor accepts zero worker threads and a non-zero blocking limit.
        let defaults = unsafe {
            ok_or_panic(get_multithreaded_task_executor(
                0,
                4,
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        unsafe { free_task_executor(defaults) };
        Ok(())
    }

    // Test building an engine via the FFI builder with custom read-path I/O concurrency, then
    // exercising the read path (snapshot) to confirm the configured engine works.
    #[cfg(feature = "default-engine-base")]
    #[rstest]
    #[case(4, 8)]
    #[case(0, 0)]
    fn test_setting_io_concurrency(
        #[case] buffer_size: usize,
        #[case] batch_size: usize,
    ) -> KernelResult<()> {
        use delta_kernel::object_store::local::LocalFileSystem;
        use tempfile::tempdir;

        let tmp_dir = tempdir()?;
        let tmp_path = tmp_dir.path();
        let table_root = tmp_path
            .to_str()
            .ok_or_else(|| delta_kernel::KernelError::generic("Invalid path"))?;
        let storage = Arc::new(LocalFileSystem::new());

        let protocol_and_metadata = METADATA
            .lines()
            .skip(1) // skip commitInfo
            .collect::<Vec<_>>()
            .join("\n");

        {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(async {
                add_commit(&table_root, storage.as_ref(), 0, protocol_and_metadata).await?;
                add_commit(
                    &table_root,
                    storage.as_ref(),
                    1,
                    actions_to_string(vec![
                        TestAction::Add("file1.parquet".into()),
                        TestAction::Add("file2.parquet".into()),
                    ]),
                )
                .await?;
                Ok::<_, delta_kernel::KernelError>(())
            })?;
        }

        let builder = unsafe {
            ok_or_panic(get_engine_builder(
                kernel_string_slice!(table_root),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let builder = unsafe { builder_with_io_concurrency(builder, buffer_size, batch_size) };
        let engine = unsafe { ok_or_panic(builder_build(builder)) };

        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };
        let version = unsafe { version(snapshot.shallow_copy()) };
        assert_eq!(version, 1);

        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_snapshot_partition_cols() -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///test_table/";

        add_commit(
            table_root,
            storage.as_ref(),
            0,
            actions_to_string_partitioned(vec![TestAction::Metadata]),
        )
        .await?;
        let engine = DefaultEngineBuilder::new(storage.clone()).build();
        let engine = engine_to_handle(Arc::new(engine), TEST_ERROR_ALLOCATORS);

        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };

        let partition_count = unsafe { get_partition_column_count(snapshot.shallow_copy()) };
        assert_eq!(partition_count, 1, "Should have one partition");

        let partition_iter = unsafe { get_partition_columns(snapshot.shallow_copy()) };

        #[unsafe(no_mangle)]
        extern "C" fn visit_partition(_context: NullableCvoid, slice: KernelStringSlice) {
            let s = unsafe { String::try_from_slice(&slice) }.unwrap();
            assert_eq!(s.as_str(), "val", "Partition col should be 'val'");
        }
        while unsafe { string_slice_next(partition_iter.shallow_copy(), None, visit_partition) } {
            // validate happens inside visit_partition
        }

        unsafe { free_string_slice_data(partition_iter) }
        unsafe { free_snapshot(snapshot) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn allocate_null_err_okay() -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///";

        add_commit(
            table_root,
            storage.as_ref(),
            0,
            actions_to_string(vec![TestAction::Metadata]),
        )
        .await?;
        let engine = DefaultEngineBuilder::new(storage.clone()).build();
        let engine = engine_to_handle(
            Arc::new(engine),
            ErrorAllocators {
                allocate_kernel_error: allocate_null_err,
                ..TEST_ERROR_ALLOCATORS
            },
        );

        // Get a non-existent snapshot, this will call allocate_null_err
        let snapshot_at_non_existent_version = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 1);
            snapshot_builder_build(ptr)
        };
        assert!(snapshot_at_non_existent_version.is_err());

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_snapshot_log_tail() -> KernelResult<()> {
        let table_root = "memory:///test_table/";
        let (storage, engine, snap) =
            make_catalog_managed_engine_and_v0_snapshot(table_root).await?;
        unsafe { free_snapshot(snap) };
        let commit1 = add_staged_commit(
            table_root,
            storage.as_ref(),
            1,
            actions_to_string(vec![TestAction::Add("path1".into())]),
        )
        .await?;

        let commit1_path = format!(
            "{}_delta_log/_staged_commits/{}",
            table_root,
            commit1.filename().unwrap()
        );
        let log_path =
            log_path::FfiLogPath::new(kernel_string_slice!(commit1_path), 123456789, 100);
        let log_tail = [log_path];
        let log_tail = log_path::LogPathArray {
            ptr: log_tail.as_ptr(),
            len: log_tail.len(),
        };
        let snapshot = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ));
            let ptr = ok_or_panic(snapshot_builder_with_log_tail(ptr, log_tail.clone()));
            let ptr = snapshot_builder_with_max_catalog_version(ptr, 1);
            ok_or_panic(snapshot_builder_build(ptr))
        };
        let snapshot_version = unsafe { version(snapshot.shallow_copy()) };
        assert_eq!(snapshot_version, 1);

        // Test for failure when not passing in max_catalog_version
        let invalid_snapshot = unsafe {
            snapshot_at_version_with_log_tail(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
                1,
                log_tail.clone(),
                None, // max_catalog_version
            )
        };
        assert_extern_result_error_with_message(
            invalid_snapshot,
            FFIKernelError::MaxCatalogVersionError,
            Some(concat!(
                "Max catalog version error: Max catalog version is required when providing ",
                "staged commits. ",
                "Use with_max_catalog_version()."
            )),
        );

        // Test getting snapshot at version
        let snapshot2 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 1);
            let ptr = ok_or_panic(snapshot_builder_with_log_tail(ptr, log_tail));
            let ptr = snapshot_builder_with_max_catalog_version(ptr, 1);
            ok_or_panic(snapshot_builder_build(ptr))
        };
        let snapshot_version = unsafe { version(snapshot2.shallow_copy()) };
        assert_eq!(snapshot_version, 1);

        unsafe { free_snapshot(snapshot) }
        unsafe { free_snapshot(snapshot2) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn test_snapshot_catalog_bound_validation_for_latest_and_explicit_versions(
        #[values(false, true)] catalog_managed: bool,
        #[values(None, Some(0), Some(1))] requested_version: Option<Version>,
        #[values(None, Some(0))] max_catalog_version: Option<Version>,
    ) -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let table_root = "memory:///test_table/";
        let actions = if catalog_managed {
            actions_to_string_catalog_managed(vec![TestAction::Metadata])
        } else {
            actions_to_string(vec![TestAction::Metadata])
        };
        add_commit(table_root, storage.as_ref(), 0, actions).await?;
        add_commit(table_root, storage.as_ref(), 1, "{}".into()).await?;
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(storage).build()),
            TEST_ERROR_ALLOCATORS,
        );

        let result = unsafe {
            let builder = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(table_root),
                engine.shallow_copy(),
            ));
            let builder = if let Some(version) = requested_version {
                snapshot_builder_with_version(builder, version)
            } else {
                builder
            };
            let builder = if let Some(max_catalog_version) = max_catalog_version {
                snapshot_builder_with_max_catalog_version(builder, max_catalog_version)
            } else {
                builder
            };
            snapshot_builder_build(builder)
        };
        let expected_error = if requested_version == Some(1) && max_catalog_version == Some(0) {
            Some("Max catalog version error: Requested version 1 exceeds max catalog version 0")
        } else if catalog_managed && requested_version.is_none() && max_catalog_version.is_none() {
            Some(concat!(
                "Max catalog version error: Max catalog version is required when loading the ",
                "latest catalog-managed snapshot. Use with_max_catalog_version()."
            ))
        } else {
            None
        };
        if let Some(message) = expected_error {
            assert_extern_result_error_with_message(
                result,
                FFIKernelError::MaxCatalogVersionError,
                Some(message),
            );
        } else {
            let snapshot = ok_or_panic(result);
            assert_eq!(
                unsafe { version(snapshot.shallow_copy()) },
                requested_version.or(max_catalog_version).unwrap_or(1)
            );
            unsafe { free_snapshot(snapshot) };
        }

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_builder_from_existing_snapshot_advances_to_latest_and_pinned_version()
    -> KernelResult<()> {
        let path = "memory:///";
        let (storage, engine, snapshot_at_v0) = make_engine_and_v0_snapshot(path).await?;
        assert_eq!(unsafe { version(snapshot_at_v0.shallow_copy()) }, 0);

        add_commit(
            path,
            storage.as_ref(),
            1,
            actions_to_string(vec![TestAction::Add("file1.parquet".into())]),
        )
        .await?;
        add_commit(
            path,
            storage.as_ref(),
            2,
            actions_to_string(vec![TestAction::Add("file2.parquet".into())]),
        )
        .await?;

        let snapshot_at_v2 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder_from(
                snapshot_at_v0.shallow_copy(),
                engine.shallow_copy(),
            ));
            ok_or_panic(snapshot_builder_build(ptr))
        };
        assert_eq!(unsafe { version(snapshot_at_v2.shallow_copy()) }, 2);

        let snapshot_at_v1 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder_from(
                snapshot_at_v0.shallow_copy(),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 1);
            ok_or_panic(snapshot_builder_build(ptr))
        };
        assert_eq!(unsafe { version(snapshot_at_v1.shallow_copy()) }, 1);

        unsafe { free_snapshot(snapshot_at_v2) }
        unsafe { free_snapshot(snapshot_at_v1) }
        unsafe { free_snapshot(snapshot_at_v0) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_builder_from_existing_snapshot_rejects_earlier_version() -> KernelResult<()> {
        let path = "memory:///";
        let (storage, engine, snapshot_at_v0) = make_engine_and_v0_snapshot(path).await?;

        add_commit(
            path,
            storage.as_ref(),
            1,
            actions_to_string(vec![TestAction::Add("file1.parquet".into())]),
        )
        .await?;
        add_commit(
            path,
            storage.as_ref(),
            2,
            actions_to_string(vec![TestAction::Add("file2.parquet".into())]),
        )
        .await?;

        // build a v2 snapshot to use as the base
        let snapshot_at_v2 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder_from(
                snapshot_at_v0.shallow_copy(),
                engine.shallow_copy(),
            ));
            ok_or_panic(snapshot_builder_build(ptr))
        };
        assert_eq!(unsafe { version(snapshot_at_v2.shallow_copy()) }, 2);

        // pinning to a version older than the hint snapshot is rejected
        let result = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder_from(
                snapshot_at_v2.shallow_copy(),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 1);
            snapshot_builder_build(ptr)
        };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::GenericError,
            Some(
                "Generic delta kernel error: Requested snapshot version 1 is older than snapshot hint version 2",
            ),
        );

        unsafe { free_snapshot(snapshot_at_v2) }
        unsafe { free_snapshot(snapshot_at_v0) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_snapshot_with_prev_snapshot_and_log_tail() -> KernelResult<()> {
        let path = "memory:///";
        let (storage, engine, snapshot_at_v0) =
            make_catalog_managed_engine_and_v0_snapshot(path).await?;
        assert_eq!(unsafe { version(snapshot_at_v0.shallow_copy()) }, 0);

        // Add staged commit (version 1)
        let commit1 = add_staged_commit(
            path,
            storage.as_ref(),
            1,
            actions_to_string(vec![TestAction::Add("path1.parquet".into())]),
        )
        .await?;

        // Add another staged commit (version 2)
        let commit2 = add_staged_commit(
            path,
            storage.as_ref(),
            2,
            actions_to_string(vec![TestAction::Add("path2.parquet".into())]),
        )
        .await?;

        // Build log tail with both commits
        let commit1_path = format!(
            "{}_delta_log/_staged_commits/{}",
            path,
            commit1.filename().unwrap()
        );
        let commit2_path = format!(
            "{}_delta_log/_staged_commits/{}",
            path,
            commit2.filename().unwrap()
        );
        let log_path1 =
            log_path::FfiLogPath::new(kernel_string_slice!(commit1_path), 123456789, 100);
        let log_path2 =
            log_path::FfiLogPath::new(kernel_string_slice!(commit2_path), 123456790, 101);
        let log_tail = [log_path1, log_path2];
        let log_tail_array = log_path::LogPathArray {
            ptr: log_tail.as_ptr(),
            len: log_tail.len(),
        };

        let snapshot_at_v2 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder_from(
                snapshot_at_v0.shallow_copy(),
                engine.shallow_copy(),
            ));
            let ptr = ok_or_panic(snapshot_builder_with_log_tail(ptr, log_tail_array.clone()));
            let ptr = snapshot_builder_with_max_catalog_version(ptr, 2);
            ok_or_panic(snapshot_builder_build(ptr))
        };
        assert_eq!(unsafe { version(snapshot_at_v2.shallow_copy()) }, 2);

        let snapshot_at_v1 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder_from(
                snapshot_at_v0.shallow_copy(),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 1);
            let ptr = ok_or_panic(snapshot_builder_with_log_tail(ptr, log_tail_array));
            let ptr = snapshot_builder_with_max_catalog_version(ptr, 2);
            ok_or_panic(snapshot_builder_build(ptr))
        };
        assert_eq!(unsafe { version(snapshot_at_v1.shallow_copy()) }, 1);

        unsafe { free_snapshot(snapshot_at_v2) }
        unsafe { free_snapshot(snapshot_at_v1) }
        unsafe { free_snapshot(snapshot_at_v0) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_builder_from_table_path_builds_latest_version() -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let path = "memory:///";
        add_commit(
            path,
            storage.as_ref(),
            0,
            actions_to_string(vec![TestAction::Metadata]),
        )
        .await?;
        add_commit(
            path,
            storage.as_ref(),
            1,
            actions_to_string(vec![TestAction::Add("file1.parquet".into())]),
        )
        .await?;
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(storage).build()),
            TEST_ERROR_ALLOCATORS,
        );

        let snapshot_at_v1 = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(path),
                engine.shallow_copy(),
            ));
            ok_or_panic(snapshot_builder_build(ptr))
        };
        assert_eq!(unsafe { version(snapshot_at_v1.shallow_copy()) }, 1);

        unsafe { free_snapshot(snapshot_at_v1) }
        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_free_snapshot_builder_without_building() -> KernelResult<()> {
        let path = "memory:///";
        let (_, engine, snap) = make_engine_and_v0_snapshot(path).await?;
        unsafe { free_snapshot(snap) };

        let ptr = unsafe {
            ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(path),
                engine.shallow_copy(),
            ))
        };

        unsafe { free_snapshot_builder(ptr) };
        unsafe { free_engine(engine) }
        Ok(())
    }

    // === Shared visitor state and callbacks for protocol/metadata tests ===

    const METADATA_WITH_FORMAT_OPTIONS: &str = concat!(
        r#"{"commitInfo":{"timestamp":1587968586154,"operation":"WRITE","#,
        r#""operationParameters":{},"isBlindAppend":true}}"#,
        "\n",
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        "\n",
        r#"{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","#,
        r#""name":"my_table","description":"A test table","#,
        r#""format":{"provider":"parquet","options":{"compression":"zstd","#,
        r#""custom.option":"arbitrary value"}},"#,
        r#""schemaString":"{\"type\":\"struct\",\"fields\":[]}","#,
        r#""partitionColumns":[],"configuration":{},"createdTime":1587968585495}}"#,
    );

    struct ProtocolVisitState {
        min_reader: i32,
        min_writer: i32,
        reader_features: Vec<String>,
        writer_features: Vec<String>,
    }

    impl ProtocolVisitState {
        fn new() -> Self {
            Self {
                min_reader: 0,
                min_writer: 0,
                reader_features: Vec::new(),
                writer_features: Vec::new(),
            }
        }
    }

    extern "C" fn protocol_version_cb(ctx: NullableCvoid, min_reader: i32, min_writer: i32) {
        let state = unsafe { &mut *(ctx.unwrap().as_ptr() as *mut ProtocolVisitState) };
        state.min_reader = min_reader;
        state.min_writer = min_writer;
    }

    extern "C" fn protocol_feature_cb(
        ctx: NullableCvoid,
        is_reader: bool,
        feature: KernelStringSlice,
    ) {
        let state = unsafe { &mut *(ctx.unwrap().as_ptr() as *mut ProtocolVisitState) };
        let name = unsafe { String::try_from_slice(&feature) }.unwrap();
        if is_reader {
            state.reader_features.push(name);
        } else {
            state.writer_features.push(name);
        }
    }

    /// Visit protocol on a snapshot and return the collected state.
    fn collect_protocol_state(snap: &handle::Handle<SharedSnapshot>) -> ProtocolVisitState {
        let proto = unsafe { snapshot_get_protocol(snap.shallow_copy()) };
        let mut state = ProtocolVisitState::new();
        let ctx = Some(NonNull::from_mut(&mut state).cast());
        unsafe {
            visit_protocol(
                proto.shallow_copy(),
                ctx,
                protocol_version_cb,
                protocol_feature_cb,
            )
        };
        unsafe { free_protocol(proto) };
        state
    }

    // === visit_protocol tests ===

    #[tokio::test]
    async fn test_visit_protocol_legacy() -> KernelResult<()> {
        let (engine, snap) = setup_snapshot(METADATA.to_string()).await?;
        let state = collect_protocol_state(&snap);

        assert_eq!(state.min_reader, 1);
        assert_eq!(state.min_writer, 2);
        assert!(state.reader_features.is_empty());
        assert!(state.writer_features.is_empty());

        unsafe { free_snapshot(snap) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_builder_with_nonexistent_path_returns_error() -> KernelResult<()> {
        let storage = Arc::new(InMemory::new());
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(storage).build()),
            TEST_ERROR_ALLOCATORS,
        );

        let result = unsafe {
            let invalid_path = "not a valid url!";
            get_snapshot_builder(kernel_string_slice!(invalid_path), engine.shallow_copy())
        };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::InvalidTableLocationError,
            None,
        );

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[rstest]
    #[case::latest(None)]
    #[case::at_version(Some(0))]
    #[tokio::test]
    async fn test_builder_on_empty_table_root_reports_missing_table_only_at_latest(
        #[case] version: Option<Version>,
    ) {
        let path = "memory:///";
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(Arc::new(InMemory::new())).build()),
            TEST_ERROR_ALLOCATORS,
        );

        let result = unsafe {
            let builder = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(path),
                engine.shallow_copy(),
            ));
            let builder = match version {
                Some(version) => snapshot_builder_with_version(builder, version),
                None => builder,
            };
            snapshot_builder_build(builder)
        };
        match version {
            None => assert_extern_result_delta_error(
                result,
                "DELTA_PATH_DOES_NOT_EXIST",
                "memory:/// doesn't exist, or is not a Delta table.",
            ),
            Some(_) => assert_extern_result_error_with_message(
                result,
                FFIKernelError::EmptyLogError,
                Some("No table version found."),
            ),
        }

        unsafe { free_engine(engine) }
    }

    #[tokio::test]
    async fn test_builder_at_nonexistent_version_returns_error() -> KernelResult<()> {
        let path = "memory:///";
        let (_, engine, snap) = make_engine_and_v0_snapshot(path).await?;
        unsafe { free_snapshot(snap) };

        let result = unsafe {
            let ptr = ok_or_panic(get_snapshot_builder(
                kernel_string_slice!(path),
                engine.shallow_copy(),
            ));
            let ptr = snapshot_builder_with_version(ptr, 99);
            snapshot_builder_build(ptr)
        };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::MissingVersionError,
            Some("Table version 1 is missing or unavailable for this log operation."),
        );

        unsafe { free_engine(engine) }
        Ok(())
    }

    #[tokio::test]
    async fn test_visit_protocol_with_features() -> KernelResult<()> {
        let (engine, snap) = setup_snapshot(METADATA_WITH_FEATURES.to_string()).await?;
        let state = collect_protocol_state(&snap);

        assert_eq!(state.min_reader, 3);
        assert_eq!(state.min_writer, 7);
        assert_eq!(state.reader_features, vec!["columnMapping"]);
        let mut wf = state.writer_features.clone();
        wf.sort();
        assert_eq!(wf, vec!["columnMapping", "domainMetadata", "rowTracking"]);

        unsafe { free_snapshot(snap) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    const METADATA_WITHOUT_CREATED_TIME: &str = concat!(
        r#"{"commitInfo":{"timestamp":1587968586154,"operation":"WRITE","operationParameters":{},"isBlindAppend":true}}"#,
        "\n",
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        "\n",
        r#"{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{}}}"#,
    );

    #[rstest]
    #[case::default(
        METADATA,
        "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
        None,
        None,
        Some(1587968585495),
        &[],
        &[]
    )]
    #[case::with_name_and_configuration(
        METADATA_WITH_FEATURES,
        "deadbeef-1234-5678-abcd-000000000000",
        Some("test_table"),
        None,
        Some(1234567890000),
        &[],
        &[
            ("delta.columnMapping.mode", "name"),
            ("delta.rowTracking.enabled", "true"),
            ("delta.rowTracking.materializedRowIdColumnName", "_row_id"),
            ("delta.rowTracking.materializedRowCommitVersionColumnName", "_row_commit_version"),
        ]
    )]
    #[case::with_description_and_format_options(
        METADATA_WITH_FORMAT_OPTIONS,
        "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
        Some("my_table"),
        Some("A test table"),
        Some(1587968585495),
        &[("compression", "zstd"), ("custom.option", "arbitrary value")],
        &[]
    )]
    #[case::with_table_properties(
        METADATA_WITH_TABLE_PROPERTIES,
        "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
        None,
        None,
        Some(1587968585495),
        &[],
        &[("delta.appendOnly", "true"), ("custom.key", "custom_value")]
    )]
    #[case::without_created_time(
        METADATA_WITHOUT_CREATED_TIME,
        "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
        None,
        None,
        None,
        &[],
        &[]
    )]
    #[tokio::test]
    async fn test_visit_metadata(
        #[case] metadata: &str,
        #[case] id: &str,
        #[case] name: Option<&str>,
        #[case] description: Option<&str>,
        #[case] created_time: Option<i64>,
        #[case] format_options: &[(&str, &str)],
        #[case] configuration: &[(&str, &str)],
    ) -> KernelResult<()> {
        fn to_map(entries: &[(&str, &str)]) -> HashMap<String, String> {
            entries
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect()
        }
        // Copies the borrowed view into an owned `Metadata` before the callback returns.
        extern "C" fn collect(ctx: NullableCvoid, metadata: *const delta_types::FfiMetadata) {
            let result = unsafe { &mut *(ctx.unwrap().as_ptr() as *mut Option<Metadata>) };
            *result = Some(unsafe { (*metadata).try_to_kernel() }.unwrap());
        }
        let (engine, snap) = setup_snapshot(metadata.to_string()).await?;

        let mut visited: Option<Metadata> = None;
        let ctx = Some(NonNull::from(&mut visited).cast());
        unsafe { snapshot_visit_metadata(snap.shallow_copy(), ctx, collect) };
        let visited = visited.expect("visitor was not invoked");
        assert_eq!(visited.id(), id);
        assert_eq!(visited.name(), name);
        assert_eq!(visited.description(), description);
        assert_eq!(visited.format_provider(), "parquet");
        assert_eq!(visited.format_options(), &to_map(format_options));
        assert_eq!(visited.created_time(), created_time);
        assert_eq!(visited.configuration(), &to_map(configuration));

        unsafe { free_snapshot(snap) };
        unsafe { free_engine(engine) };
        Ok(())
    }
}
