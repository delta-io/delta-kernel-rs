//! Scan related ffi code

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::ffi::c_void;
use std::sync::{Arc, Mutex};

#[cfg(feature = "declarative-plans")]
use delta_kernel::scan::ScanMetadataReplayBase;
#[cfg(feature = "tracing")]
use delta_kernel::scan::StructStats;
use delta_kernel::scan::state::{DvInfo, ScanFile};
use delta_kernel::scan::{PartitionValuesOptions, Scan, ScanBuilder, ScanMetadata, StatsOptions};
use delta_kernel::schema::{MetadataKey, MetadataValue};
use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::{Expression, ExpressionRef, KernelError, KernelResult, Result, ResultIterator};
use delta_kernel_ffi_macros::handle_descriptor;
use derive_more::From;
use tracing::{debug, trace};
use url::Url;

use super::handle::Handle;
use crate::delta_types::FfiColumnNameArray;
#[cfg(feature = "default-engine-base")]
use crate::engine_data::ArrowFFIData;
use crate::error::{ErrorAllocators, IntoExternResult};
use crate::expressions::SharedExpression;
use crate::expressions::kernel_visitor::{KernelExpressionVisitorState, unwrap_kernel_predicate};
use crate::panic::catch_panic;
use crate::schema_visitor::{KernelSchemaVisitorState, extract_kernel_schema};
use crate::{
    AllocateStringFn, ExternEngine, ExternResult, KernelBoolSlice, KernelRowIndexArray,
    KernelStringSlice, NullableCvoid, OptionalValue, SharedExternEngine, SharedSchema,
    SharedSnapshot, TryFromStringSlice, kernel_string_slice, unwrap_and_parse_path_as_url,
};

#[handle_descriptor(target=Scan, mutable=false, sized=true)]
pub struct SharedScan;

#[handle_descriptor(target=ScanMetadata, mutable=false, sized=true)]
pub struct SharedScanMetadata;

/// Boxed scan metadata iterator stored behind [`ScanMetadataIterator`]'s mutex.
type ScanMetadataIter = Box<dyn ResultIterator<ScanMetadata>>;

/// An opaque, exclusive handle owning a [`ScanBuilder`].
///
/// The caller must eventually either call [`scan_builder_build`] (which consumes the handle
/// and produces a [`SharedScan`]) or [`free_scan_builder`] (which drops it without building).
#[handle_descriptor(target=ScanBuilder, mutable=true, sized=true)]
pub struct ExclusiveScanBuilder;

/// Configuration for the stats output requested from scan metadata.
///
/// The default behavior is `JsonOnly`.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum FfiStatsOptions {
    /// Emit JSON stats only.
    JsonOnly,
    /// Emit all indexed struct stats without synthesizing JSON stats.
    AllStruct,
    /// Emit both JSON stats and all indexed struct stats.
    All,
    /// Emit no stats and disable kernel data skipping.
    None,
    /// Emit struct stats for these logical column paths, regardless of the indexed set.
    /// Unresolvable names fail when the scan is built. An empty array emits no struct stats,
    /// while predicate-only stats may still be read for skipping. JSON is not synthesized.
    StructColumns(FfiColumnNameArray),
    /// Emit all indexed struct stats plus these logical column paths. Unresolvable extra names
    /// are ignored with a warning. An empty array is equivalent to `AllStruct`.
    /// JSON is not synthesized.
    AllStructWithExtraIndexed(FfiColumnNameArray),
}

impl FfiStatsOptions {
    /// Builds a view using column paths borrowed for the enclosing callback.
    #[cfg(feature = "tracing")]
    pub(crate) fn from_kernel(stats: &StatsOptions, columns: FfiColumnNameArray) -> Self {
        match stats.struct_stats() {
            StructStats::None if stats.synthesize_json() => Self::JsonOnly,
            StructStats::None => Self::None,
            StructStats::AllIndexed { .. } if stats.synthesize_json() => Self::All,
            StructStats::AllIndexed { extra_indexed } if extra_indexed.is_empty() => {
                Self::AllStruct
            }
            StructStats::AllIndexed { .. } => Self::AllStructWithExtraIndexed(columns),
            StructStats::Columns { .. } => Self::StructColumns(columns),
        }
    }

    /// Copy borrowed logical column paths into owned kernel options.
    ///
    /// # Safety
    ///
    /// Column arrays and all nested slices must follow the [`crate::FfiSlice`] contract and
    /// remain valid for this call. Path segments are field names, not dotted strings.
    pub(crate) unsafe fn try_to_kernel(&self) -> KernelResult<StatsOptions> {
        Ok(match self {
            Self::JsonOnly => StatsOptions::json_only(),
            Self::AllStruct => StatsOptions::all_struct(),
            Self::All => StatsOptions::all(),
            Self::None => StatsOptions::none(),
            Self::StructColumns(columns) => {
                StatsOptions::struct_columns(unsafe { columns.try_to_column_names() }?)
            }
            Self::AllStructWithExtraIndexed(columns) => {
                let column_names = unsafe { columns.try_to_column_names() };
                StatsOptions::all_struct_with_extra_indexed(column_names?)
            }
        })
    }
}

/// Configuration for the partition-value output requested from scan metadata.
///
/// The default behavior is `StringMapOnly`.
///
/// cbindgen:prefix-with-name=true
// TODO(#3609): Support connector-supplied timestamp timezones.
#[repr(C)]
pub enum FfiPartitionValuesOptions {
    /// Emit only the raw string map.
    StringMapOnly,
    /// Also emit the typed `partitionValues_parsed` struct.
    WithStruct,
}

impl From<FfiPartitionValuesOptions> for PartitionValuesOptions {
    fn from(options: FfiPartitionValuesOptions) -> Self {
        match options {
            FfiPartitionValuesOptions::StringMapOnly => Self::string_map_only(),
            FfiPartitionValuesOptions::WithStruct => Self::with_struct(),
        }
    }
}

/// A predicate that can be used to skip data when scanning.
///
/// Used by [`scan`] and [`scan_builder_with_predicate`]. The engine provides a pointer to its
/// native predicate along with a visitor function that recursively visits it. This engine state
/// must remain valid for the duration of the call. The kernel allocates visitor state internally,
/// which becomes the second argument to the visitor invocation. Thanks to this double indirection,
/// engine and kernel each retain ownership of their respective objects with no need to coordinate
/// memory lifetimes.
#[repr(C)]
pub struct EnginePredicate {
    pub predicate: *mut c_void,
    pub visitor:
        extern "C" fn(predicate: *mut c_void, state: &mut KernelExpressionVisitorState) -> usize,
}

/// An engine-provided schema along with a visitor function to convert it to a kernel schema.
///
/// Used by [`scan`] and [`scan_builder_with_schema`] for projection pushdown, and by
/// [`new_create_table_txn_builder`] to specify the table schema at creation time. The engine
/// provides a pointer to its native schema representation along with a visitor function. The
/// kernel allocates visitor state internally, which becomes the second argument to the schema
/// visitor invocation. Thanks to this double indirection, engine and kernel each retain
/// ownership of their respective objects with no need to coordinate memory lifetimes.
///
/// [`new_create_table_txn_builder`]: crate::transaction::new_create_table_txn_builder
#[repr(C)]
pub struct EngineSchema {
    pub schema: *mut c_void,
    pub visitor: extern "C" fn(schema: *mut c_void, state: &mut KernelSchemaVisitorState) -> usize,
}

/// An engine-provided expression along with a visitor function to convert
/// it to a kernel expression.
///
/// The engine provides a pointer to its own expression representation, along
/// with a visitor function that can convert it to a kernel expression by
/// calling the appropriate visitor methods on the kernel's
/// `KernelExpressionVisitorState`. The visitor function returns an expression
/// ID that can be converted to a kernel expression handle.
#[repr(C)]
pub struct EngineExpression {
    pub expression: *mut c_void,
    pub visitor:
        extern "C" fn(expression: *mut c_void, state: &mut KernelExpressionVisitorState) -> usize,
}

/// Drop a `SharedScanMetadata`.
///
/// # Safety
///
/// Caller is responsible for passing a valid scan data handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_scan_metadata(scan_metadata: Handle<SharedScanMetadata>) {
    unsafe { scan_metadata.drop_handle() }
}

/// Get a selection vector out of a [`SharedScanMetadata`] struct
///
/// # Safety
/// Engine is responsible for providing valid pointers for each argument
#[unsafe(no_mangle)]
pub unsafe extern "C" fn selection_vector_from_scan_metadata(
    scan_metadata: Handle<SharedScanMetadata>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<KernelBoolSlice> {
    let result = catch_panic(|| {
        let scan_metadata = unsafe { scan_metadata.as_ref() };
        selection_vector_from_scan_metadata_impl(scan_metadata)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

fn selection_vector_from_scan_metadata_impl(
    scan_metadata: &ScanMetadata,
) -> KernelResult<KernelBoolSlice> {
    Ok(scan_metadata.scan_files.selection_vector().to_vec().into())
}

/// Drops a scan.
///
/// # Safety
/// Caller is responsible for passing a valid scan handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_scan(scan: Handle<SharedScan>) {
    unsafe { scan.drop_handle() }
}

/// Get a [`Scan`] over the table specified by the passed snapshot. It is the responsibility of the
/// _engine_ to free this scan when complete by calling [`free_scan`].
///
/// # Safety
///
/// Caller is responsible for passing a valid snapshot pointer, and engine pointer
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    predicate: Option<&mut EnginePredicate>,
    schema: Option<&EngineSchema>,
) -> ExternResult<Handle<SharedScan>> {
    let snapshot = unsafe { snapshot.clone_as_arc() };
    let result = catch_panic(|| scan_impl(snapshot, predicate, schema));
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Decode an [`EnginePredicate`] into a kernel [`Predicate`] by running the engine's visitor.
///
/// Returns an error if the visitor fails to produce a valid predicate (i.e. returns an invalid
/// expression ID). A `None` result from the visitor indicates the engine-side predicate
/// construction failed, which would silently widen to a full scan if ignored.
pub(crate) fn decode_engine_predicate(
    predicate: &mut EnginePredicate,
) -> KernelResult<delta_kernel::Predicate> {
    let mut visitor_state = KernelExpressionVisitorState::default();
    let pred_id = (predicate.visitor)(predicate.predicate, &mut visitor_state);
    unwrap_kernel_predicate(&mut visitor_state, pred_id).ok_or_else(|| {
        delta_kernel::KernelError::generic(
            "engine predicate visitor returned an invalid expression ID; \
             predicate could not be decoded",
        )
    })
}

/// Decode an [`EnginePredicate`] and apply it to a [`ScanBuilder`].
///
/// Returns an error if the engine's visitor fails to produce a valid predicate; see
/// [`decode_engine_predicate`].
fn apply_predicate(
    builder: ScanBuilder,
    predicate: &mut EnginePredicate,
) -> KernelResult<ScanBuilder> {
    let predicate = decode_engine_predicate(predicate)?;
    debug!("Got predicate: {:#?}", predicate);
    Ok(builder.with_predicate(Some(Arc::new(predicate))))
}

/// Decode an [`EngineSchema`] and apply it as a column projection to a [`ScanBuilder`].
///
/// Returns an error if the schema visitor produces an invalid schema.
fn apply_schema(builder: ScanBuilder, schema: &EngineSchema) -> KernelResult<ScanBuilder> {
    let mut visitor_state = KernelSchemaVisitorState::default();
    let schema_id = (schema.visitor)(schema.schema, &mut visitor_state);
    let schema = extract_kernel_schema(&mut visitor_state, schema_id)?;
    debug!("FFI scan projection schema: {:#?}", schema);
    Ok(builder.with_schema(Arc::new(schema)))
}

fn scan_impl(
    snapshot: SnapshotRef,
    predicate: Option<&mut EnginePredicate>,
    schema: Option<&EngineSchema>,
) -> delta_kernel::Result<Handle<SharedScan>> {
    let mut scan_builder = snapshot.scan_builder();
    if let Some(predicate) = predicate {
        scan_builder = apply_predicate(scan_builder, predicate)?;
    }
    if let Some(schema) = schema {
        scan_builder = apply_schema(scan_builder, schema)?;
    }
    Ok(Arc::new(scan_builder.build()?).into())
}

/// Create a [`ScanBuilder`] for the given snapshot.
///
/// The caller owns the returned handle and must eventually call either
/// [`scan_builder_build`] to produce a [`SharedScan`], or [`free_scan_builder`] to drop it
/// without building.
///
/// This function is infallible; constructing a [`ScanBuilder`] from a snapshot always succeeds.
///
/// # Safety
///
/// `snapshot` must be a valid [`SharedSnapshot`] handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_builder(
    snapshot: Handle<SharedSnapshot>,
) -> Handle<ExclusiveScanBuilder> {
    let snapshot = unsafe { snapshot.clone_as_arc() };
    Box::new(snapshot.scan_builder()).into()
}

/// Attach a caller-supplied identifier to this scan's metadata metric events.
///
/// Copies the identifier before returning. Repeated calls replace the previous value; an empty
/// value clears it. Invalid UTF-8 or a null pointer with nonzero length returns an error.
///
/// # Safety
///
/// `builder` and `engine` must be valid handles. This call borrows `engine` and consumes `builder`
/// on both success and error. The input builder must not be used or freed afterward; the caller
/// owns the returned builder on success. `correlation_id` is borrowed for this call. If its
/// pointer is non-null, it must address `len` readable bytes until the call returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_builder_with_correlation_id(
    builder: Handle<ExclusiveScanBuilder>,
    engine: Handle<SharedExternEngine>,
    correlation_id: KernelStringSlice,
) -> ExternResult<Handle<ExclusiveScanBuilder>> {
    let builder = unsafe { builder.into_inner() };
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        unsafe { correlation_id.try_to_string() }
            .map(|id| Box::new(builder.with_correlation_id(id)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Apply a predicate to an [`ExclusiveScanBuilder`] for data skipping and row-level filtering.
///
/// Consumes the `builder` handle and returns a new handle with the predicate applied. The
/// `builder` handle must not be used after this call. Returns an error if the engine's predicate
/// visitor fails to produce a valid predicate (i.e. returns an invalid expression ID). On error,
/// the builder is dropped.
///
/// # Safety
///
/// `builder` and `engine` must be valid handles. The `builder` handle must not be used after this
/// call. `predicate` must be a valid, non-null [`EnginePredicate`] whose `visitor` and `predicate`
/// fields are safe to call and read.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_builder_with_predicate(
    builder: Handle<ExclusiveScanBuilder>,
    engine: Handle<SharedExternEngine>,
    predicate: &mut EnginePredicate,
) -> ExternResult<Handle<ExclusiveScanBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let builder = unsafe { builder.into_inner() };
    let result = catch_panic(|| apply_predicate(*builder, predicate).map(|b| Box::new(b).into()));
    unsafe { result.into_extern_result(&engine) }
}

/// Apply a column projection schema to an [`ExclusiveScanBuilder`].
///
/// Consumes the `builder` handle and returns a new handle with the schema applied. The `builder`
/// handle must not be used after this call. Returns an error if the schema visitor produces an
/// invalid schema, such as a non-struct root or unconsumed field IDs. On error, the builder is
/// dropped.
///
/// # Safety
///
/// `builder` and `engine` must be valid handles. The `builder` handle must not be used after this
/// call. `schema` must be a valid, non-null [`EngineSchema`] whose `visitor` and `schema` fields
/// are safe to call and read.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_builder_with_schema(
    builder: Handle<ExclusiveScanBuilder>,
    engine: Handle<SharedExternEngine>,
    schema: &EngineSchema,
) -> ExternResult<Handle<ExclusiveScanBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| scan_builder_with_schema_impl(builder, schema));
    unsafe { result.into_extern_result(&engine) }
}

fn scan_builder_with_schema_impl(
    builder: Handle<ExclusiveScanBuilder>,
    schema: &EngineSchema,
) -> KernelResult<Handle<ExclusiveScanBuilder>> {
    let builder = unsafe { builder.into_inner() };
    Ok(Box::new(apply_schema(*builder, schema)?).into())
}

/// Configure how stats are included in the resulting scan metadata.
///
/// Replaces the previous stats options. Consumes `builder` on success and error, borrows `engine`
/// and `options`, and copies any borrowed column paths before returning. Returns a replacement
/// builder, or an error for invalid slices or UTF-8. Missing per-file statistics do not prune
/// files.
///
/// # Safety
///
/// `builder` and `engine` must be valid handles. The consumed builder must not be reused or freed.
/// `options` must contain a valid variant. All nested column slices must remain valid for this
/// call and follow the [`crate::FfiSlice`] contract. Path segments are logical field names,
/// not dotted strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_builder_with_stats(
    builder: Handle<ExclusiveScanBuilder>,
    engine: Handle<SharedExternEngine>,
    options: &FfiStatsOptions,
) -> ExternResult<Handle<ExclusiveScanBuilder>> {
    let builder = unsafe { builder.into_inner() };
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        unsafe { options.try_to_kernel() }
            .map(|options| Box::new(builder.with_stats(options)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Configure how partition values are included in the resulting scan metadata.
///
/// Consumes the `builder` handle and returns a new handle with `options` applied. The caller must
/// replace its builder handle with the returned handle. The old handle must not be reused or
/// freed. Calls replace the previous partition-value options.
///
/// # Safety
///
/// `builder` must be a valid handle that has not been consumed or freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_builder_with_partition_values(
    builder: Handle<ExclusiveScanBuilder>,
    options: FfiPartitionValuesOptions,
) -> Handle<ExclusiveScanBuilder> {
    let builder = unsafe { builder.into_inner() };
    Box::new(builder.with_partition_values(options.into())).into()
}

/// Consume an [`ExclusiveScanBuilder`] and produce a [`SharedScan`].
///
/// The `builder` handle is consumed and must not be used afterward. On error, the builder is
/// dropped and an error is returned. It is the responsibility of the caller to free the returned
/// scan handle by calling [`free_scan`].
///
/// # Safety
///
/// `builder` and `engine` must be valid handles. The `builder` handle must not be used after
/// this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_builder_build(
    builder: Handle<ExclusiveScanBuilder>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<SharedScan>> {
    let engine = unsafe { engine.as_ref() };
    let builder = unsafe { builder.into_inner() };
    let result = catch_panic(|| builder.build().map(|scan| Arc::new(scan).into()));
    unsafe { result.into_extern_result(&engine) }
}

/// Free an [`ExclusiveScanBuilder`] without building a scan.
///
/// Only call this if you will not call [`scan_builder_build`]. If you have already called
/// [`scan_builder_build`], the builder handle was consumed and this must not be called.
///
/// # Safety
///
/// `builder` must be a valid handle that has not been previously consumed or freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_scan_builder(builder: Handle<ExclusiveScanBuilder>) {
    unsafe { builder.drop_handle() }
}

/// Return an owned reference to the snapshot used to build `scan`.
///
/// Borrows `scan` without consuming it. The returned snapshot handle may outlive the scan and must
/// be released with [`free_snapshot`](crate::free_snapshot). This does not rebuild the snapshot or
/// perform engine I/O.
///
/// # Safety
///
/// `scan` must be a valid, live [`SharedScan`] handle for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_snapshot(scan: Handle<SharedScan>) -> Handle<SharedSnapshot> {
    let scan = unsafe { scan.as_ref() };
    Arc::clone(scan.snapshot()).into()
}

/// Get the table root of a scan.
///
/// # Safety
/// Engine is responsible for providing a valid scan pointer and allocate_fn (for allocating the
/// string)
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_table_root(
    scan: Handle<SharedScan>,
    allocate_fn: AllocateStringFn,
) -> NullableCvoid {
    let scan = unsafe { scan.as_ref() };
    let table_root = scan.table_root().to_string();
    allocate_fn(kernel_string_slice!(table_root))
}

/// Get the logical (i.e. output) schema of a scan.
///
/// # Safety
/// Engine is responsible for providing a valid `SharedScan` handle
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_logical_schema(scan: Handle<SharedScan>) -> Handle<SharedSchema> {
    let scan = unsafe { scan.as_ref() };
    scan.logical_schema().clone().into()
}

/// Get the kernel view of the physical read schema that an engine should read from parquet file in
/// a scan
///
/// # Safety
/// Engine is responsible for providing a valid `SharedScan` handle
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_physical_schema(scan: Handle<SharedScan>) -> Handle<SharedSchema> {
    let scan = unsafe { scan.as_ref() };
    scan.physical_schema().clone().into()
}

/// Metadata replay base selected by declarative metadata scan planning.
///
/// cbindgen:prefix-with-name=true
#[cfg(feature = "declarative-plans")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum FfiScanMetadataReplayBaseKind {
    /// Replay starts from retained CRC `allFiles`.
    CrcWithAllFiles = 0,
    /// Replay starts from the selected checkpoint.
    Checkpoint = 1,
    /// Replay starts from commit log actions only.
    LogOnly = 2,
    /// The snapshot uses scan-planning gates that this zero-I/O signal cannot resolve.
    Unsupported = 3,
}

/// Zero-I/O metadata replay-base signal for a snapshot.
#[cfg(feature = "declarative-plans")]
#[derive(Debug, PartialEq)]
#[repr(C)]
pub struct FfiScanMetadataReplayBase {
    pub kind: FfiScanMetadataReplayBaseKind,
    /// Set only when `kind` is `CrcWithAllFiles`.
    pub crc_version: OptionalValue<u64>,
    /// Set only when `kind` is `CrcWithAllFiles`.
    pub tail_commit_count: OptionalValue<u64>,
}

#[cfg(feature = "declarative-plans")]
impl From<ScanMetadataReplayBase> for FfiScanMetadataReplayBase {
    fn from(base: ScanMetadataReplayBase) -> Self {
        match base {
            ScanMetadataReplayBase::CrcWithAllFiles {
                version,
                tail_commit_count,
            } => Self {
                kind: FfiScanMetadataReplayBaseKind::CrcWithAllFiles,
                crc_version: OptionalValue::Some(version),
                tail_commit_count: OptionalValue::Some(tail_commit_count),
            },
            ScanMetadataReplayBase::Checkpoint => Self {
                kind: FfiScanMetadataReplayBaseKind::Checkpoint,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            },
            ScanMetadataReplayBase::LogOnly => Self {
                kind: FfiScanMetadataReplayBaseKind::LogOnly,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            },
            ScanMetadataReplayBase::Unsupported => Self {
                kind: FfiScanMetadataReplayBaseKind::Unsupported,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            },
            _ => Self {
                kind: FfiScanMetadataReplayBaseKind::Unsupported,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            },
        }
    }
}

/// Returns the replay base that declarative metadata scan planning selects for this snapshot.
///
/// This is a cheap, side-effect-free signal. It uses only state already retained by the snapshot
/// and never reads checkpoint metadata, checkpoint Parquet footers, checkpoint files, or CRC files.
/// When it returns `CrcWithAllFiles`, building the declarative metadata scan plan for the same
/// snapshot starts from CRC `allFiles` and does not open any checkpoint file for the replay base.
/// Adaptive metadata snapshots return `Unsupported` because the planner has checkpoint-action
/// gates that can require engine I/O.
/// The engine handle is used only to allocate errors.
///
/// # Safety
/// The snapshot and engine handles are borrowed and must remain valid for this call.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_scan_metadata_replay_base(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<FfiScanMetadataReplayBase> {
    let result: KernelResult<FfiScanMetadataReplayBase> = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        Ok(FfiScanMetadataReplayBase::from(
            snapshot.reader().get_scan_metadata_replay_base(),
        ))
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Build the declarative metadata-scan [`Plan`](delta_kernel::plans::ir::plan::Plan) for a scan and
/// return it as proto-serialized [`Operation`](delta_kernel::Operation) bytes.
///
/// On success, returns an [`OptionalValue`]:
/// - [`OptionalValue::Some`] wraps a [`KernelOwnedBytes`](crate::KernelOwnedBytes) buffer holding
///   the proto-serialized `delta.kernel.operation.Operation` message (a `QueryPlan`). The engine
///   owns the buffer and must free it with [`free_kernel_bytes`](crate::free_kernel_bytes).
/// - [`OptionalValue::None`] means there is no plan to execute because the scan's predicate
///   statically skips all files.
///
/// # Safety
///
/// Caller must pass a valid [`SharedScan`] handle and a valid [`SharedExternEngine`] handle. This
/// function borrows but does not consume either handle; the caller retains ownership of both.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_declarative_metadata_plan(
    scan: Handle<SharedScan>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<OptionalValue<crate::KernelOwnedBytes>> {
    let scan = unsafe { scan.as_ref() };
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let inner_engine = extern_engine.engine();
        scan_declarative_metadata_plan_impl(scan, inner_engine.as_ref())
    });
    unsafe { result.into_extern_result(&extern_engine) }
}

#[cfg(feature = "declarative-plans")]
fn scan_declarative_metadata_plan_impl(
    scan: &Scan,
    engine: &dyn delta_kernel::Engine,
) -> KernelResult<OptionalValue<crate::KernelOwnedBytes>> {
    let plan = scan.declarative_metadata_scan_plan(engine)?;
    Ok(plan
        .map(|plan| {
            delta_kernel::Operation::QueryPlan(plan)
                .to_proto_bytes()
                .into()
        })
        .into())
}

// Intentionally opaque to the engine.
//
// TODO: This approach liberates the engine from having to worry about mutual exclusion, but that
// means kernel made the decision of how to achieve thread safety. This may not be desirable if the
// engine is single-threaded, or has its own mutual exclusion mechanisms. Deadlock is even a
// conceivable risk, if this interacts poorly with engine's mutual exclusion mechanism.
pub struct ScanMetadataIterator {
    // Mutex -> Allow the iterator to be accessed safely by multiple threads.
    data: Mutex<ScanMetadataIter>,

    // Also keep a reference to the external engine for its error allocator. The default Parquet
    // and Json handlers don't hold any reference to the tokio reactor they rely on, so the
    // iterator terminates early if the last engine goes out of scope.
    engine: Arc<dyn ExternEngine>,
}

impl ScanMetadataIterator {
    /// Acquire the iterator's mutex, returning a guard the caller can drain. While the
    /// guard is alive, concurrent `scan_metadata_next` calls on the same handle block.
    pub(crate) fn lock_iter(&self) -> KernelResult<std::sync::MutexGuard<'_, ScanMetadataIter>> {
        self.data
            .lock()
            .map_err(|_| KernelError::generic("poisoned scan-metadata iterator mutex"))
    }
}

#[handle_descriptor(target=ScanMetadataIterator, mutable=false, sized=true)]
pub struct SharedScanMetadataIterator;

impl Drop for ScanMetadataIterator {
    fn drop(&mut self) {
        trace!("dropping ScanMetadataIterator");
    }
}

/// Get an iterator over the data needed to perform a scan. This will return a
/// [`ScanMetadataIterator`] which can be passed to [`scan_metadata_next`] to get the
/// actual data in the iterator.
///
/// # Safety
///
/// Engine is responsible for passing a valid [`SharedExternEngine`] and [`SharedScan`]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_metadata_iter_init(
    engine: Handle<SharedExternEngine>,
    scan: Handle<SharedScan>,
) -> ExternResult<Handle<SharedScanMetadataIterator>> {
    let result = catch_panic(|| {
        let engine = unsafe { engine.clone_as_arc() };
        let scan = unsafe { scan.as_ref() };
        scan_metadata_iter_init_impl(&engine, scan)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

fn scan_metadata_iter_init_impl(
    engine: &Arc<dyn ExternEngine>,
    scan: &Scan,
) -> Result<Handle<SharedScanMetadataIterator>> {
    let scan_metadata = scan.scan_metadata(engine.engine().as_ref())?;
    let data = ScanMetadataIterator {
        data: Mutex::new(Box::new(scan_metadata)),
        engine: engine.clone(),
    };
    Ok(Arc::new(data).into())
}

/// Call the provided `engine_visitor` on the next scan metadata item. The visitor will be provided
/// with a [`SharedScanMetadata`], which contains the actual scan files and the associated selection
/// vector. It is the responsibility of the _engine_ to free the associated resources after use by
/// calling [`free_engine_data`] and [`free_bool_slice`] respectively.
///
/// # Safety
///
/// The iterator must be valid (returned by [scan_metadata_iter_init]) and not yet freed by
/// [`free_scan_metadata_iter`]. The visitor function pointer must be non-null.
///
/// [`free_bool_slice`]: crate::free_bool_slice
/// [`free_engine_data`]: crate::free_engine_data
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_metadata_next(
    data: Handle<SharedScanMetadataIterator>,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(
        engine_context: NullableCvoid,
        scan_metadata: Handle<SharedScanMetadata>,
    ),
) -> ExternResult<bool> {
    let panic_engine = unsafe { data.as_ref() }.engine.clone();
    let result = catch_panic(|| {
        let data = unsafe { data.as_ref() };
        scan_metadata_next_impl(data, engine_context, engine_visitor)
    });
    unsafe { result.into_extern_result(&panic_engine.as_ref()) }
}
fn scan_metadata_next_impl(
    data: &ScanMetadataIterator,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(
        engine_context: NullableCvoid,
        scan_metadata: Handle<SharedScanMetadata>,
    ),
) -> Result<bool> {
    let mut data = data.lock_iter()?;
    if let Some(scan_metadata) = data.next().transpose()? {
        (engine_visitor)(engine_context, Arc::new(scan_metadata).into());
        Ok(true)
    } else {
        Ok(false)
    }
}

/// # Safety
///
/// Caller is responsible for (at most once) passing a valid pointer returned by a call to
/// [`scan_metadata_iter_init`].
// we should probably be consistent with drop vs. free on engine side (probably the latter is more
// intuitive to non-rust code)
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_scan_metadata_iter(data: Handle<SharedScanMetadataIterator>) {
    unsafe { data.drop_handle() }
}

/// Give engines an easy way to consume stats
#[repr(C)]
pub struct Stats {
    /// For any file where the deletion vector is not present (see [`DvInfo::has_vector`]), the
    /// `num_records` statistic must be present and accurate, and must equal the number of records
    /// in the data file. In the presence of Deletion Vectors the statistics may be somewhat
    /// outdated, i.e. not reflecting deleted rows yet.
    pub num_records: u64,
}

/// Contains information that can be used to get a selection vector. If `has_vector` is false, that
/// indicates there is no selection vector to consider. It is always possible to get a vector out of
/// a `DvInfo`, but if `has_vector` is false it will just be an empty vector (indicating all
/// selected). Without this there's no way for a connector using ffi to know if a &DvInfo actually
/// has a vector in it. We have has_vector() on the rust side, but this isn't exposed via ffi. So
/// this just wraps the &DvInfo in another struct which includes a boolean that says if there is a
/// dv to consider or not.  This allows engines to ignore dv info if there isn't any without needing
/// to make another ffi call at all.
#[repr(C)]
pub struct CDvInfo<'a> {
    info: &'a DvInfo,
    has_vector: bool,
}

/// This callback will be invoked for each valid file that needs to be read for a scan.
///
/// The arguments to the callback are:
/// * `context`: a `void*` context this can be anything that engine needs to pass through to each
///   call
/// * `path`: a `KernelStringSlice` which is the path to the file
/// * `size`: an `i64` which is the size of the file
/// * `mod_time`: an `i64` which is the time the file was created, as milliseconds since the epoch
/// * `dv_info`: a [`CDvInfo`] struct, which allows getting the selection vector for this file
/// * `transform`: An optional expression that, if not `NULL`, _must_ be applied to physical data to
///   convert it to the correct logical format. If this is `NULL`, no transform is needed.
/// * `partition_values`: [DEPRECATED] a `HashMap<String, String>` which are partition values
type CScanCallback = extern "C" fn(
    engine_context: NullableCvoid,
    path: KernelStringSlice,
    size: i64,
    mod_time: i64,
    stats: Option<&Stats>,
    dv_info: &CDvInfo,
    transform: Option<&Expression>,
    partition_map: &CStringMap,
);

#[derive(Default, From)]
pub struct CStringMap {
    values: HashMap<String, String>,
}

#[unsafe(no_mangle)]
/// allow probing into a CStringMap. If the specified key is in the map, kernel will call
/// allocate_fn with the value associated with the key and return the value returned from that
/// function. If the key is not in the map, this will return NULL
///
/// # Safety
///
/// The engine is responsible for providing a valid [`CStringMap`] pointer and [`KernelStringSlice`]
pub unsafe extern "C" fn get_from_string_map(
    map: &CStringMap,
    key: KernelStringSlice,
    allocate_fn: AllocateStringFn,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<NullableCvoid> {
    let result = catch_panic(|| get_from_string_map_impl(map, key, allocate_fn));
    unsafe { result.into_extern_result(&engine.as_ref()) }
}
fn get_from_string_map_impl(
    map: &CStringMap,
    key: KernelStringSlice,
    allocate_fn: AllocateStringFn,
) -> KernelResult<NullableCvoid> {
    let string_key = unsafe { TryFromStringSlice::try_from_slice(&key) }?;
    Ok(map
        .values
        .get(string_key)
        .and_then(|v| allocate_fn(kernel_string_slice!(v))))
}

/// Visit all values in a CStringMap. The callback will be called once for each element of the map
///
/// # Safety
///
/// The engine is responsible for providing a valid [`CStringMap`] pointer and callback
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_string_map(
    map: &CStringMap,
    engine_context: NullableCvoid,
    visitor: extern "C" fn(
        engine_context: NullableCvoid,
        key: KernelStringSlice,
        value: KernelStringSlice,
    ),
) {
    for (key, val) in map.values.iter() {
        visitor(
            engine_context,
            kernel_string_slice!(key),
            kernel_string_slice!(val),
        );
    }
}

// === Typed field metadata ===

/// The type of a [`MetadataValue`] carried across the FFI boundary. Each value is delivered as a
/// string (via `Display`); this tag tells the engine how to interpret it: a signed 64-bit integer,
/// a plain string, a boolean value, or arbitrary JSON text.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CMetadataValueKind {
    MetadataNumber = 0,
    MetadataString = 1,
    MetadataBoolean = 2,
    MetadataJson = 3,
}

impl From<&MetadataValue> for CMetadataValueKind {
    fn from(val: &MetadataValue) -> Self {
        match val {
            MetadataValue::Number(_) => CMetadataValueKind::MetadataNumber,
            MetadataValue::String(_) => CMetadataValueKind::MetadataString,
            MetadataValue::Boolean(_) => CMetadataValueKind::MetadataBoolean,
            MetadataValue::Other(_) => CMetadataValueKind::MetadataJson,
        }
    }
}

/// A field-metadata map that preserves each value's [`MetadataValue`] type. Used for schema field
/// metadata, where the kernel knows each value's type; the engine recovers that type via
/// [`CMetadataValueKind`] rather than inferring it from the key name.
///
/// An engine metadata callback also uses this map to accumulate incoming field metadata. That map
/// is owned by Kernel and exclusively borrowed for the callback duration; the engine must not
/// retain it.
#[derive(Default, From)]
pub struct CMetadataMap {
    values: HashMap<MetadataKey, MetadataValue>,
}

impl CMetadataMap {
    /// Insert a value without replacing an existing key.
    pub(crate) fn insert(&mut self, key: MetadataKey, value: MetadataValue) -> KernelResult<()> {
        match self.values.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(value);
                Ok(())
            }
            Entry::Occupied(entry) => Err(KernelError::schema(format!(
                "Duplicate metadata key: {}",
                entry.key()
            ))),
        }
    }

    /// Consume the map and return its metadata values.
    pub(crate) fn into_values(self) -> HashMap<MetadataKey, MetadataValue> {
        self.values
    }
}

/// Probe a [`CMetadataMap`] for a single key. If the key is present, kernel calls `allocate_fn`
/// with its value rendered to a string, writes the value's [`CMetadataValueKind`] to `kind_out`
/// (unless `kind_out` is null), and returns the pointer `allocate_fn` produced. If the key is
/// absent, returns NULL and leaves `kind_out` untouched.
///
/// # Safety
///
/// The engine is responsible for providing a valid [`CMetadataMap`] pointer, [`KernelStringSlice`],
/// and (when non-null) a valid `kind_out` pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_from_metadata_map(
    map: &CMetadataMap,
    key: KernelStringSlice,
    kind_out: *mut CMetadataValueKind,
    allocate_fn: AllocateStringFn,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<NullableCvoid> {
    let result = catch_panic(|| get_from_metadata_map_impl(map, key, kind_out, allocate_fn));
    unsafe { result.into_extern_result(&engine.as_ref()) }
}
fn get_from_metadata_map_impl(
    map: &CMetadataMap,
    key: KernelStringSlice,
    kind_out: *mut CMetadataValueKind,
    allocate_fn: AllocateStringFn,
) -> KernelResult<NullableCvoid> {
    let string_key = unsafe { TryFromStringSlice::try_from_slice(&key) }?;
    let Some(val) = map.values.get(string_key) else {
        return Ok(None);
    };
    if !kind_out.is_null() {
        let kind = CMetadataValueKind::from(val);
        unsafe { *kind_out = kind };
    }
    let value = val.to_string();
    Ok(allocate_fn(kernel_string_slice!(value)))
}

/// Visit all entries in a [`CMetadataMap`]. The callback is invoked once per entry with the key,
/// the value's [`CMetadataValueKind`], and the value rendered to a string. The engine uses the
/// kind to parse the string back into a typed value.
///
/// # Safety
///
/// The engine is responsible for providing a valid [`CMetadataMap`] pointer and callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_metadata_map(
    map: &CMetadataMap,
    engine_context: NullableCvoid,
    visitor: extern "C" fn(
        engine_context: NullableCvoid,
        key: KernelStringSlice,
        kind: CMetadataValueKind,
        value: KernelStringSlice,
    ),
) {
    for (key, val) in &map.values {
        let key = key.as_str();
        let kind = CMetadataValueKind::from(val);
        let value = val.to_string();
        visitor(
            engine_context,
            kernel_string_slice!(key),
            kind,
            kernel_string_slice!(value),
        );
    }
}

/// Transformation expressions that need to be applied to each row `i` in ScanMetadata. You can use
/// [`get_transform_for_row`] to get the transform for a particular row. If that returns an
/// associated expression, it _must_ be applied to the data read from the file specified by the
/// row. The resultant schema for this expression is guaranteed to be [`scan_logical_schema()`]. If
/// `get_transform_for_row` returns `NULL` no expression need be applied and the data read from disk
/// is already in the correct logical state.
///
/// NB: If you are using `visit_scan_metadata` you don't need to worry about dealing with probing
/// `CTransforms`. The callback will be invoked with the correct transform for you.
pub struct CTransforms {
    transforms: Vec<Option<ExpressionRef>>,
}

impl CTransforms {
    /// A [`CTransforms`] carrying no per-row transforms, so [`get_transform_for_row`] returns
    /// `NULL` for every row. Used by scan paths (e.g. incremental scan) that never rewrite rows.
    #[cfg(feature = "default-engine-base")]
    pub(crate) fn empty() -> Self {
        Self {
            transforms: Vec::new(),
        }
    }
}

#[unsafe(no_mangle)]
/// Allow getting the transform for a particular row. If the requested row is outside the range of
/// the passed `CTransforms` returns `NULL`, otherwise returns the element at the index of the
/// specified row. See also [`CTransforms`] above.
///
/// # Safety
///
/// The engine is responsible for providing a valid [`CTransforms`] pointer, and for checking if the
/// return value is `NULL` or not.
pub unsafe extern "C" fn get_transform_for_row(
    row: usize,
    transforms: &CTransforms,
) -> OptionalValue<Handle<SharedExpression>> {
    transforms
        .transforms
        .get(row)
        .cloned()
        .flatten()
        .map(Into::into)
        .into()
}

/// Returns the number of rows removed by `dv_info`, or [`OptionalValue::None`] if there is no
/// deletion vector. Reads descriptor metadata without loading the deletion vector.
///
/// A negative cardinality returns a deletion-vector error allocated by `error_allocators`.
/// The caller owns the returned error and must free it.
///
/// # Safety
///
/// `error_allocators` must point to an initialized [`ErrorAllocators`] for this call. Its context
/// and callbacks must remain valid for every use and support concurrent calls if shared across
/// threads.
///
/// `dv_info` must be a valid pointer to a [`DvInfo`], borrowed for the duration of this call.
/// When obtained from the `info` field of [`CDvInfo`], it is valid only during the scan callback.
/// `error_allocators` must be a valid error allocator and copy any message it retains.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn cardinality_from_dv(
    dv_info: &DvInfo,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<OptionalValue<u64>> {
    let result = catch_panic(|| dv_info.cardinality().map(Into::into));
    unsafe { result.into_extern_result(&*error_allocators) }
}

/// Get a selection vector out of a [`DvInfo`] struct
///
/// # Safety
/// Engine is responsible for providing valid pointers for each argument
#[unsafe(no_mangle)]
pub unsafe extern "C" fn selection_vector_from_dv(
    dv_info: &DvInfo,
    engine: Handle<SharedExternEngine>,
    root_url: KernelStringSlice,
) -> ExternResult<KernelBoolSlice> {
    let result = catch_panic(|| {
        let engine = unsafe { engine.as_ref() };
        let root_url = unsafe { unwrap_and_parse_path_as_url(root_url) };
        selection_vector_from_dv_impl(dv_info, engine, root_url)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

fn selection_vector_from_dv_impl(
    dv_info: &DvInfo,
    extern_engine: &dyn ExternEngine,
    root_url: KernelResult<Url>,
) -> Result<KernelBoolSlice> {
    match dv_info.get_selection_vector(extern_engine.engine().as_ref(), &root_url?)? {
        Some(v) => Ok(v.into()),
        None => Ok(KernelBoolSlice::empty()),
    }
}

/// Get a vector of row indexes out of a [`DvInfo`] struct
///
/// # Safety
/// Engine is responsible for providing valid pointers for each argument
#[unsafe(no_mangle)]
pub unsafe extern "C" fn row_indexes_from_dv(
    dv_info: &DvInfo,
    engine: Handle<SharedExternEngine>,
    root_url: KernelStringSlice,
) -> ExternResult<KernelRowIndexArray> {
    let result = catch_panic(|| {
        let engine = unsafe { engine.as_ref() };
        let root_url = unsafe { unwrap_and_parse_path_as_url(root_url) };
        row_indexes_from_dv_impl(dv_info, engine, root_url)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

fn row_indexes_from_dv_impl(
    dv_info: &DvInfo,
    extern_engine: &dyn ExternEngine,
    root_url: KernelResult<Url>,
) -> Result<KernelRowIndexArray> {
    match dv_info.get_row_indexes(extern_engine.engine().as_ref(), &root_url?)? {
        Some(v) => Ok(v.into()),
        None => Ok(KernelRowIndexArray::empty()),
    }
}

// Wrapper function that gets called by the kernel, transforms the arguments to make the ffi-able,
// and then calls the ffi specified callback
fn rust_callback(context: &mut ContextWrapper, scan_file: ScanFile) {
    let transform = scan_file.transform.map(|e| e.as_ref().clone());
    let partition_map = CStringMap {
        values: scan_file.partition_values,
    };
    let stats = scan_file.stats.map(|ks| Stats {
        num_records: ks.num_records,
    });
    let cdv_info = CDvInfo {
        info: &scan_file.dv_info,
        has_vector: scan_file.dv_info.has_vector(),
    };
    let path = scan_file.path.as_str();
    (context.callback)(
        context.engine_context,
        kernel_string_slice!(path),
        scan_file.size,
        scan_file.modification_time,
        stats.as_ref(),
        &cdv_info,
        transform.as_ref(),
        &partition_map,
    );
}

// Wrap up stuff from C so we can pass it through to our callback
struct ContextWrapper {
    engine_context: NullableCvoid,
    callback: CScanCallback,
}

/// Shim for ffi to call visit_scan_metadata. This will generally be called when iterating through
/// scan data which provides the [`SharedScanMetadata`] as each element in the iterator.
///
/// # Safety
/// engine is responsible for passing a valid [`SharedScanMetadata`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn visit_scan_metadata(
    scan_metadata: Handle<SharedScanMetadata>,
    engine: Handle<SharedExternEngine>,
    engine_context: NullableCvoid,
    callback: CScanCallback,
) -> ExternResult<bool> {
    let result = catch_panic(|| {
        let scan_metadata = unsafe { scan_metadata.as_ref() };
        visit_scan_metadata_impl(scan_metadata, engine_context, callback)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}
fn visit_scan_metadata_impl(
    scan_metadata: &ScanMetadata,
    engine_context: NullableCvoid,
    callback: CScanCallback,
) -> KernelResult<bool> {
    let context_wrapper = ContextWrapper {
        engine_context,
        callback,
    };
    scan_metadata.visit_scan_files(context_wrapper, rust_callback)?;
    Ok(true)
}

// === Arrow batch-mode scan metadata ===

/// Result of [`scan_metadata_next_arrow`]: an Arrow C Data Interface batch, a selection
/// vector, and per-row transformation expressions.
///
/// The engine must free this by calling [`free_scan_metadata_arrow_result`] exactly once.
#[cfg(feature = "default-engine-base")]
#[repr(C)]
pub struct ScanMetadataArrowResult {
    /// Arrow C Data Interface batch containing scan file metadata (path, size, stats, etc.).
    pub arrow_data: ArrowFFIData,
    /// Boolean selection vector indicating active rows. Length equals the batch row count;
    /// `true` at index `i` means row `i` should be processed.
    pub selection_vector: KernelBoolSlice,
    /// Opaque pointer to per-row transformation expressions. Use [`get_transform_for_row`]
    /// with a row index to retrieve the transform for that row. If non-null, the transform
    /// must be applied to data read from the file to produce the correct logical schema.
    /// Owned by this struct and freed by [`free_scan_metadata_arrow_result`].
    pub transforms: *mut CTransforms,
}

/// Get the next scan metadata batch as Arrow via the C Data Interface.
///
/// Advances the iterator by one batch and returns a [`ScanMetadataArrowResult`] containing:
/// - An Arrow RecordBatch with scan row schema columns (path, size, modificationTime, stats,
///   deletionVector, fileConstantValues)
/// - A boolean selection vector indicating active rows (true = selected)
/// - Per-row transformation expressions (use [`get_transform_for_row`] to access)
///
/// Returns `Ok(non-null)` with the next batch, `Ok(null)` when the iterator is exhausted,
/// or `Err` if an error occurred during iteration.
///
/// This is an alternative to the callback-based [`scan_metadata_next`] +
/// [`visit_scan_metadata`] path, avoiding per-row FFI overhead.
///
/// # Safety
///
/// `data` must be a valid [`SharedScanMetadataIterator`] handle.
/// `engine` must be a valid [`SharedExternEngine`] handle.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scan_metadata_next_arrow(
    data: Handle<SharedScanMetadataIterator>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<*mut ScanMetadataArrowResult> {
    let result = catch_panic(|| {
        let data = unsafe { data.as_ref() };
        scan_metadata_next_arrow_impl(data)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

#[cfg(feature = "default-engine-base")]
fn scan_metadata_next_arrow_impl(
    data: &ScanMetadataIterator,
) -> Result<*mut ScanMetadataArrowResult> {
    let mut iter = data
        .data
        .lock()
        .map_err(|_| KernelError::generic("poisoned mutex"))?;

    match iter.next().transpose()? {
        Some(scan_metadata) => {
            let (engine_data, selection_vector) = scan_metadata.scan_files.into_parts();
            let arrow_data = ArrowFFIData::try_from_engine_data(engine_data)?;
            let result = Box::new(ScanMetadataArrowResult {
                arrow_data,
                selection_vector: selection_vector.into(),
                transforms: Box::into_raw(Box::new(CTransforms {
                    transforms: scan_metadata.scan_file_transforms,
                })),
            });
            Ok(Box::into_raw(result))
        }
        None => Ok(std::ptr::null_mut()),
    }
}

/// Free a [`ScanMetadataArrowResult`] returned by [`scan_metadata_next_arrow`].
///
/// # Safety
///
/// `result` must be a valid pointer returned by [`scan_metadata_next_arrow`], or null.
/// Must be called at most once per result.
#[cfg(feature = "default-engine-base")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_scan_metadata_arrow_result(result: *mut ScanMetadataArrowResult) {
    if result.is_null() {
        return;
    }
    let ScanMetadataArrowResult {
        arrow_data,
        selection_vector,
        transforms,
    } = unsafe { *Box::from_raw(result) };
    // KernelBoolSlice owns a Vec<bool> allocation; reconstitute and drop to free
    let _ = unsafe { selection_vector.into_vec() };
    // ArrowFFIData's FFI_ArrowArray/FFI_ArrowSchema have Drop impls that call
    // their release callbacks if non-null. If the consumer already imported the
    // data (calling release), the pointers are null and drop is a no-op.
    drop(arrow_data);
    // CTransforms was heap-allocated; reconstitute the Box and drop it
    drop(unsafe { Box::from_raw(transforms) });
}

#[cfg(test)]
mod scan_builder_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use std::ffi::{c_char, c_void};
    use std::sync::Arc;

    use delta_kernel::metrics::MetricEvent;
    use rstest::rstest;
    use test_utils::{CapturingReporter, TestAction, actions_to_string};
    #[cfg(feature = "geo-type-in-dev")]
    use url::Url;

    use super::{
        EnginePredicate, EngineSchema, FfiStatsOptions, free_scan, free_scan_builder, scan_builder,
        scan_builder_build, scan_builder_with_correlation_id, scan_builder_with_predicate,
        scan_builder_with_schema, scan_builder_with_stats, scan_logical_schema, scan_snapshot,
    };
    use crate::delta_types::{FfiColumnName, FfiColumnNameArray};
    use crate::error::FFIKernelError;
    use crate::expressions::kernel_visitor::{
        KernelExpressionVisitorState, visit_expression_column, visit_expression_literal_int,
        visit_predicate_lt,
    };
    #[cfg(feature = "geo-type-in-dev")]
    use crate::ffi_test_utils::build_snapshot;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_with_message,
        install_thread_local_metrics_reporter, ok_or_panic, recover_error, setup_snapshot,
    };
    use crate::schema_visitor::{
        KernelSchemaVisitorState, visit_field_integer, visit_field_struct,
    };
    use crate::{
        ExternResult, FfiSlice, KernelStringSlice, free_engine, free_schema, free_snapshot,
        kernel_string_slice,
    };
    #[cfg(feature = "geo-type-in-dev")]
    use crate::{
        schema_visitor::{visit_field_geography, visit_field_geometry},
        tests::get_default_engine,
    };

    #[rstest]
    #[case::preserves_id(false, None)]
    #[case::clears_id(true, None)]
    #[case::invalid_utf8(false, Some(b"\xff".as_ptr().cast()))]
    #[case::null_pointer(false, Some(std::ptr::null()))]
    #[tokio::test]
    async fn scan_builder_correlation_id_copies_input_and_consumes_builder_on_error(
        #[case] clear: bool,
        #[case] invalid_correlation_id_ptr: Option<*const c_char>,
    ) {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let snapshot_owner = unsafe { snapshot.clone_as_arc() };
        let baseline = Arc::strong_count(&snapshot_owner);
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        assert_eq!(Arc::strong_count(&snapshot_owner), baseline + 1);
        let initial_id = "initial-request";
        let builder = unsafe {
            ok_or_panic(scan_builder_with_correlation_id(
                builder,
                engine.shallow_copy(),
                kernel_string_slice!(initial_id),
            ))
        };
        let mut id = String::from("scan-request");
        let correlation_id = match invalid_correlation_id_ptr {
            Some(ptr) => KernelStringSlice { ptr, len: 1 },
            None => kernel_string_slice!(id),
        };
        let result = unsafe {
            scan_builder_with_correlation_id(builder, engine.shallow_copy(), correlation_id)
        };
        id.clear();
        drop(id);
        if let Some(correlation_id_ptr) = invalid_correlation_id_ptr {
            let expected = if correlation_id_ptr.is_null() {
                FFIKernelError::GenericError
            } else {
                FFIKernelError::Utf8Error
            };
            assert_extern_result_error_with_message(result, expected, None);
        } else {
            let builder = ok_or_panic(result);
            let builder = if clear {
                unsafe {
                    ok_or_panic(scan_builder_with_correlation_id(
                        builder,
                        engine.shallow_copy(),
                        KernelStringSlice {
                            ptr: std::ptr::null(),
                            len: 0,
                        },
                    ))
                }
            } else {
                builder
            };
            let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
            let reporter = Arc::new(CapturingReporter::default());
            let _guard = install_thread_local_metrics_reporter(reporter.clone());
            unsafe { scan.as_ref() }
                .scan_metadata(unsafe { engine.as_ref() }.engine().as_ref())
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let completions: Vec<_> = reporter
                .events()
                .into_iter()
                .filter_map(|event| match event {
                    MetricEvent::ScanMetadataCompleted(event) => Some(event),
                    _ => None,
                })
                .collect();
            assert_eq!(completions.len(), 1);
            assert_eq!(
                completions[0].ctx.correlation_id.as_deref(),
                if clear { None } else { Some("scan-request") },
            );
            unsafe { free_scan(scan) };
        }
        assert_eq!(Arc::strong_count(&snapshot_owner), baseline);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[tokio::test]
    async fn scan_snapshot_handles_have_independent_lifetimes(
        #[values(false, true)] release_scan_first: bool,
    ) {
        let (engine, source) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(source.shallow_copy()) };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        let first = unsafe { scan_snapshot(scan.shallow_copy()) };
        let second = unsafe { scan_snapshot(scan.shallow_copy()) };
        assert!(std::ptr::eq(unsafe { source.as_ref() }, unsafe {
            first.as_ref()
        }));
        assert!(std::ptr::eq(unsafe { first.as_ref() }, unsafe {
            second.as_ref()
        }));
        unsafe { free_snapshot(source) };
        unsafe { free_snapshot(first) };

        if release_scan_first {
            unsafe { free_scan(scan) };
            assert_eq!(unsafe { second.as_ref() }.version(), 0);
            unsafe { free_snapshot(second) };
        } else {
            unsafe { free_snapshot(second) };
            let schema = unsafe { scan_logical_schema(scan.shallow_copy()) };
            assert_eq!(unsafe { schema.as_ref() }.fields().count(), 2);
            unsafe { free_schema(schema) };
            unsafe { free_scan(scan) };
        }
        unsafe { free_engine(engine) };
    }

    /// Schema visitor that produces `{id: integer (nullable)}` -- a single-column projection of
    /// the standard test table schema.
    extern "C" fn visit_id_only_schema(
        _schema_ptr: *mut c_void,
        state: &mut KernelSchemaVisitorState,
    ) -> usize {
        let id = "id";
        let id_field_id = unsafe {
            ok_or_panic(visit_field_integer(
                state,
                kernel_string_slice!(id),
                true,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let field_ids = [id_field_id];
        let schema = "schema";
        unsafe {
            ok_or_panic(visit_field_struct(
                state,
                kernel_string_slice!(schema),
                field_ids.as_ptr(),
                1,
                false,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        }
    }

    #[cfg(feature = "geo-type-in-dev")]
    extern "C" fn visit_geo_schema(
        _schema_ptr: *mut c_void,
        state: &mut KernelSchemaVisitorState,
    ) -> usize {
        let geom = "geom";
        let crs = "OGC:CRS84";
        let geom_field_id = unsafe {
            ok_or_panic(visit_field_geometry(
                state,
                kernel_string_slice!(geom),
                kernel_string_slice!(crs),
                true,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let geog = "geog";
        let algorithm = "spherical";
        let geog_field_id = unsafe {
            ok_or_panic(visit_field_geography(
                state,
                kernel_string_slice!(geog),
                kernel_string_slice!(crs),
                kernel_string_slice!(algorithm),
                true,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let field_ids = [geom_field_id, geog_field_id];
        let schema = "schema";
        unsafe {
            ok_or_panic(visit_field_struct(
                state,
                kernel_string_slice!(schema),
                field_ids.as_ptr(),
                field_ids.len(),
                false,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        }
    }

    /// Predicate visitor that constructs `id < 10`.
    extern "C" fn visit_id_lt_10(
        _pred_ptr: *mut c_void,
        state: &mut KernelExpressionVisitorState,
    ) -> usize {
        let id = "id";
        let parts = [kernel_string_slice!(id)];
        let col = unsafe {
            ok_or_panic(visit_expression_column(
                state,
                parts.as_ptr(),
                parts.len(),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let lit = visit_expression_literal_int(state, 10);
        visit_predicate_lt(state, col, lit)
    }

    #[tokio::test]
    async fn test_scan_builder_no_pushdown() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        // Full schema: both `id` and `val` columns
        let schema = unsafe { scan_logical_schema(scan.shallow_copy()) };
        let schema_ref = unsafe { schema.as_ref() };
        assert_eq!(schema_ref.fields().count(), 2);
        unsafe { free_schema(schema) };
        unsafe { free_scan(scan) };
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
    }

    #[tokio::test]
    async fn test_scan_builder_with_predicate() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let mut predicate = EnginePredicate {
            predicate: std::ptr::null_mut(),
            visitor: visit_id_lt_10,
        };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_predicate(
                builder,
                engine.shallow_copy(),
                &mut predicate,
            ))
        };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        // Predicate does not reduce columns -- full schema is still returned
        let schema = unsafe { scan_logical_schema(scan.shallow_copy()) };
        let schema_ref = unsafe { schema.as_ref() };
        assert_eq!(schema_ref.fields().count(), 2);
        unsafe { free_schema(schema) };
        unsafe { free_scan(scan) };
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
    }

    #[tokio::test]
    async fn test_scan_builder_with_schema() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let schema_arg = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_id_only_schema,
        };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_schema(
                builder,
                engine.shallow_copy(),
                &schema_arg,
            ))
        };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        // Projection to `{id}` -- only one column in the logical schema
        let schema = unsafe { scan_logical_schema(scan.shallow_copy()) };
        let schema_ref = unsafe { schema.as_ref() };
        assert_eq!(schema_ref.fields().count(), 1);
        assert!(schema_ref.field("id").is_some());
        unsafe { free_schema(schema) };
        unsafe { free_scan(scan) };
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[test]
    fn test_scan_builder_with_geo_schema() -> Result<(), Box<dyn std::error::Error>> {
        let table_path = std::fs::canonicalize("../kernel/tests/data/table-with-geo/")?;
        let table_root = Url::from_directory_path(&table_path)
            .map_err(|()| delta_kernel::KernelError::generic("invalid table path"))?
            .to_string();
        let engine = get_default_engine(&table_root);
        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_root), engine.shallow_copy()) };
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let schema_arg = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_geo_schema,
        };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_schema(
                builder,
                engine.shallow_copy(),
                &schema_arg,
            ))
        };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        let schema = unsafe { scan_logical_schema(scan.shallow_copy()) };
        let schema_ref = unsafe { schema.as_ref() };
        let table_schema = unsafe { snapshot.as_ref() }.schema();
        assert_eq!(schema_ref, table_schema.as_ref());
        unsafe { free_schema(schema) };
        unsafe { free_scan(scan) };
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_scan_builder_with_predicate_and_schema() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let mut predicate = EnginePredicate {
            predicate: std::ptr::null_mut(),
            visitor: visit_id_lt_10,
        };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_predicate(
                builder,
                engine.shallow_copy(),
                &mut predicate,
            ))
        };
        let schema_arg = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_id_only_schema,
        };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_schema(
                builder,
                engine.shallow_copy(),
                &schema_arg,
            ))
        };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        // Predicate + projection: only `id` in logical schema
        let schema = unsafe { scan_logical_schema(scan.shallow_copy()) };
        let schema_ref = unsafe { schema.as_ref() };
        assert_eq!(schema_ref.fields().count(), 1);
        assert!(schema_ref.field("id").is_some());
        unsafe { free_schema(schema) };
        unsafe { free_scan(scan) };
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
    }

    /// Schema visitor that returns a bare integer field ID (not wrapped in a struct root).
    /// `extract_kernel_schema` requires a struct root, so this produces an error.
    extern "C" fn visit_invalid_schema_not_struct(
        _schema_ptr: *mut c_void,
        state: &mut KernelSchemaVisitorState,
    ) -> usize {
        let bare_field = "bare_field";
        unsafe {
            ok_or_panic(visit_field_integer(
                state,
                kernel_string_slice!(bare_field),
                true,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        }
    }

    #[tokio::test]
    async fn test_scan_builder_with_schema_then_predicate() {
        // Verify that applying schema before predicate produces the same result as the reverse
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let schema_arg = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_id_only_schema,
        };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_schema(
                builder,
                engine.shallow_copy(),
                &schema_arg,
            ))
        };
        let mut predicate = EnginePredicate {
            predicate: std::ptr::null_mut(),
            visitor: visit_id_lt_10,
        };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_predicate(
                builder,
                engine.shallow_copy(),
                &mut predicate,
            ))
        };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        // Projection to `{id}` regardless of application order
        let schema = unsafe { scan_logical_schema(scan.shallow_copy()) };
        let schema_ref = unsafe { schema.as_ref() };
        assert_eq!(schema_ref.fields().count(), 1);
        assert!(schema_ref.field("id").is_some());
        unsafe { free_schema(schema) };
        unsafe { free_scan(scan) };
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
    }

    #[tokio::test]
    async fn test_scan_builder_with_schema_error_propagates() {
        // An invalid schema (bare primitive field, no struct root) must return ExternResult::Err
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let schema_arg = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_invalid_schema_not_struct,
        };
        let result =
            unsafe { scan_builder_with_schema(builder, engine.shallow_copy(), &schema_arg) };
        assert!(
            matches!(result, ExternResult::Err(_)),
            "expected ExternResult::Err for invalid schema"
        );
        if let ExternResult::Err(e) = result {
            let err = unsafe { recover_error(e) };
            assert_eq!(err.etype, FFIKernelError::SchemaError);
        }
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
    }

    #[tokio::test]
    async fn test_free_scan_builder_without_build() {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![TestAction::Metadata]))
            .await
            .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        // Drop without building -- must not panic or leak
        unsafe { free_scan_builder(builder) };
        unsafe { free_snapshot(snapshot) };
        unsafe { free_engine(engine) };
    }

    fn column_stats_options(extra_indexed: bool, columns: FfiColumnNameArray) -> FfiStatsOptions {
        if extra_indexed {
            FfiStatsOptions::AllStructWithExtraIndexed(columns)
        } else {
            FfiStatsOptions::StructColumns(columns)
        }
    }

    #[rstest::rstest]
    #[case::requested(false, vec!["s", "a.b"])]
    #[case::extra_indexed(true, vec!["id", "s", "a.b"])]
    #[tokio::test]
    async fn column_stats_copy_paths_and_bypass_indexed_limit(
        #[case] extra_indexed: bool,
        #[case] expected_fields: Vec<&str>,
    ) {
        let field = |name: &str, data_type: serde_json::Value| serde_json::json!({"name": name, "type": data_type, "nullable": true, "metadata": {}});
        let schema = serde_json::json!({"type": "struct", "fields": [
            field("id", serde_json::json!("integer")),
            field("s", serde_json::json!({"type": "struct", "fields": [
                field("a", serde_json::json!("integer"))
            ]})),
            field("a.b", serde_json::json!("integer")),
            field("unrequested", serde_json::json!("integer"))
        ]});
        let metadata = test_utils::METADATA
            .lines()
            .map(|line| {
                let mut action: serde_json::Value = serde_json::from_str(line).unwrap();
                if let Some(metadata) = action.get_mut("metaData") {
                    metadata["schemaString"] = serde_json::json!(schema.to_string());
                    metadata["configuration"] =
                        serde_json::json!({"delta.dataSkippingNumIndexedCols": "1"});
                }
                action.to_string()
            })
            .collect::<Vec<_>>()
            .join("\n");
        let (engine, snapshot) = setup_snapshot(metadata).await.unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_stats(
                builder,
                engine.shallow_copy(),
                &FfiStatsOptions::All,
            ))
        };
        let builder = {
            let names = [
                vec![String::from("s"), String::from("a")],
                vec![String::from("a.b")],
            ];
            let paths: Vec<Vec<_>> = names
                .iter()
                .map(|path| path.iter().map(|name| kernel_string_slice!(name)).collect())
                .collect();
            let columns: Vec<_> = paths
                .iter()
                .map(|path| FfiColumnName {
                    path: unsafe { FfiSlice::new_unsafe(path) },
                })
                .collect();
            let options = column_stats_options(extra_indexed, unsafe {
                FfiColumnNameArray::new_unsafe(&columns)
            });
            unsafe {
                ok_or_panic(scan_builder_with_stats(
                    builder,
                    engine.shallow_copy(),
                    &options,
                ))
            }
        };
        let schemas = unsafe { builder.as_ref() }
            .stats_output_schemas()
            .unwrap()
            .unwrap();
        for name in ["minValues", "maxValues", "nullCount"] {
            let field = schemas.logical.field(name).unwrap();
            let delta_kernel::schema::DataType::Struct(fields) = field.data_type() else {
                panic!("expected struct for {name}")
            };
            assert_eq!(fields.field_names().collect::<Vec<_>>(), expected_fields);
            let delta_kernel::schema::DataType::Struct(nested) =
                fields.field("s").unwrap().data_type()
            else {
                panic!("expected nested struct")
            };
            assert_eq!(nested.field_names().collect::<Vec<_>>(), vec!["a"]);
        }
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        unsafe {
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    enum ColumnStatsInput {
        Empty,
        Missing,
        NullColumns,
        NullPath,
        InvalidUtf8,
    }

    enum ColumnStatsExpected {
        Fields(&'static [&'static str]),
        SetterError(FFIKernelError),
        BuildError(&'static str),
    }

    #[rstest::rstest]
    #[case::requested_empty(false, ColumnStatsInput::Empty, ColumnStatsExpected::Fields(&[]))]
    #[case::extra_empty(true, ColumnStatsInput::Empty, ColumnStatsExpected::Fields(&["id", "val"]))]
    #[case::requested_missing(
        false,
        ColumnStatsInput::Missing,
        ColumnStatsExpected::BuildError("DELTA_COLUMN_NOT_FOUND_IN_SCHEMA")
    )]
    #[case::extra_missing(true, ColumnStatsInput::Missing,
        ColumnStatsExpected::Fields(&["id", "val"]))]
    #[case::requested_null_columns(
        false,
        ColumnStatsInput::NullColumns,
        ColumnStatsExpected::SetterError(FFIKernelError::GenericError)
    )]
    #[case::extra_null_columns(
        true,
        ColumnStatsInput::NullColumns,
        ColumnStatsExpected::SetterError(FFIKernelError::GenericError)
    )]
    #[case::requested_null_path(
        false,
        ColumnStatsInput::NullPath,
        ColumnStatsExpected::SetterError(FFIKernelError::GenericError)
    )]
    #[case::extra_null_path(
        true,
        ColumnStatsInput::NullPath,
        ColumnStatsExpected::SetterError(FFIKernelError::GenericError)
    )]
    #[case::requested_invalid_utf8(
        false,
        ColumnStatsInput::InvalidUtf8,
        ColumnStatsExpected::SetterError(FFIKernelError::Utf8Error)
    )]
    #[case::extra_invalid_utf8(
        true,
        ColumnStatsInput::InvalidUtf8,
        ColumnStatsExpected::SetterError(FFIKernelError::Utf8Error)
    )]
    #[tokio::test]
    async fn column_stats_inputs(
        #[case] extra_indexed: bool,
        #[case] input: ColumnStatsInput,
        #[case] expected: ColumnStatsExpected,
    ) {
        // GIVEN: requested or extra statistics columns encoded as valid or malformed FFI arrays.
        let (engine, snapshot) = setup_snapshot(test_utils::METADATA.to_string())
            .await
            .unwrap();
        let invalid_utf8 = [0xffu8];
        let missing_name = "missing";
        let missing = [kernel_string_slice!(missing_name)];
        let invalid_string = [crate::KernelStringSlice {
            ptr: invalid_utf8.as_ptr().cast(),
            len: 1,
        }];
        let path = match input {
            ColumnStatsInput::NullPath => FfiSlice {
                ptr: std::ptr::null(),
                len: 1,
            },
            ColumnStatsInput::InvalidUtf8 => unsafe { FfiSlice::new_unsafe(&invalid_string) },
            _ => unsafe { FfiSlice::new_unsafe(&missing) },
        };
        let columns = [FfiColumnName { path }];
        let columns = match input {
            ColumnStatsInput::Empty => FfiColumnNameArray {
                ptr: std::ptr::null(),
                len: 0,
            },
            ColumnStatsInput::NullColumns => FfiColumnNameArray {
                ptr: std::ptr::null(),
                len: 1,
            },
            _ => unsafe { FfiColumnNameArray::new_unsafe(&columns) },
        };
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let options = column_stats_options(extra_indexed, columns);
        // WHEN: the scan builder receives those statistics options through FFI.
        let result = unsafe { scan_builder_with_stats(builder, engine.shallow_copy(), &options) };
        // THEN: malformed arrays fail at the setter. Valid input yields fields or a Delta build
        // error.
        match expected {
            ColumnStatsExpected::SetterError(expected) => {
                let ExternResult::Err(error) = result else {
                    panic!("expected setter error")
                };
                assert_eq!(unsafe { recover_error(error) }.etype, expected);
            }
            expected => {
                let builder = ok_or_panic(result);
                let schemas = unsafe { builder.as_ref() }.stats_output_schemas();
                match expected {
                    ColumnStatsExpected::Fields(expected_fields) => {
                        if expected_fields.is_empty() {
                            assert!(schemas.unwrap().is_none());
                        } else {
                            let schemas = schemas.unwrap().unwrap();
                            let delta_kernel::schema::DataType::Struct(fields) =
                                schemas.logical.field("minValues").unwrap().data_type()
                            else {
                                panic!("expected struct")
                            };
                            assert_eq!(fields.field_names().collect::<Vec<_>>(), expected_fields);
                        }
                        let scan = unsafe {
                            ok_or_panic(scan_builder_build(builder, engine.shallow_copy()))
                        };
                        unsafe { free_scan(scan) };
                    }
                    ColumnStatsExpected::BuildError(expected) => {
                        assert!(schemas.is_err());
                        let ExternResult::Err(error) =
                            (unsafe { scan_builder_build(builder, engine.shallow_copy()) })
                        else {
                            panic!("expected build error")
                        };
                        assert_eq!(
                            unsafe { recover_error(error) }.condition.as_deref(),
                            Some(expected)
                        );
                    }
                    ColumnStatsExpected::SetterError(_) => unreachable!(),
                }
            }
        }
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }
}

#[cfg(all(test, feature = "default-engine-base"))]
mod scan_metadata_arrow_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use delta_kernel::arrow::array::ffi::from_ffi;
    use delta_kernel::arrow::array::{
        Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    };
    use rstest::rstest;
    use test_utils::{TestAction, actions_to_string};

    use super::{
        CTransforms, FfiPartitionValuesOptions, FfiStatsOptions, ScanMetadataArrowResult,
        SharedScan, SharedScanMetadataIterator, free_scan, free_scan_metadata_arrow_result,
        free_scan_metadata_iter, get_transform_for_row, scan_builder, scan_builder_build,
        scan_builder_with_partition_values, scan_builder_with_stats, scan_metadata_iter_init,
        scan_metadata_next_arrow_impl,
    };
    use crate::engine_data::ArrowFFIData;
    use crate::ffi_test_utils::{ok_or_panic, setup_snapshot};
    use crate::{free_engine, free_snapshot};

    /// Sets up engine, snapshot, scan, and scan metadata iterator from the given test actions.
    async fn setup_scan_iter(
        actions: Vec<TestAction>,
    ) -> (
        crate::handle::Handle<crate::SharedExternEngine>,
        crate::handle::Handle<crate::SharedSnapshot>,
        crate::handle::Handle<SharedScan>,
        crate::handle::Handle<SharedScanMetadataIterator>,
    ) {
        let (engine, snapshot) = setup_snapshot(actions_to_string(actions)).await.unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        let iter = unsafe {
            ok_or_panic(scan_metadata_iter_init(
                engine.shallow_copy(),
                scan.shallow_copy(),
            ))
        };
        (engine, snapshot, scan, iter)
    }

    /// Consume a non-null `ScanMetadataArrowResult` pointer, import the Arrow FFI data back
    /// to a `RecordBatch`, and return the batch, selection vector, and transforms.
    unsafe fn import_arrow_result(
        ptr: *mut ScanMetadataArrowResult,
    ) -> (RecordBatch, Vec<bool>, Box<CTransforms>) {
        let ScanMetadataArrowResult {
            arrow_data,
            selection_vector,
            transforms,
        } = *unsafe { Box::from_raw(ptr) };
        let ArrowFFIData { array, schema } = arrow_data;
        let array_data = unsafe { from_ffi(array, &schema) }.unwrap();
        let batch: RecordBatch = StructArray::from(array_data).into();
        let sv = unsafe { selection_vector.into_vec() };
        (batch, sv, unsafe { Box::from_raw(transforms) })
    }

    fn only_selected_row(selection_vector: &[bool]) -> usize {
        let selected_rows = selection_vector
            .iter()
            .enumerate()
            .filter_map(|(index, selected)| selected.then_some(index))
            .collect::<Vec<_>>();
        assert_eq!(selected_rows.len(), 1);
        selected_rows[0]
    }

    #[tokio::test]
    async fn returns_batch_then_null_on_exhaustion() {
        let (engine, snapshot, scan, iter) = setup_scan_iter(vec![
            TestAction::Metadata,
            TestAction::Add("file1.parquet".into()),
        ])
        .await;

        let iter_ref = unsafe { iter.as_ref() };

        // First call returns a non-null batch
        let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
        assert!(!ptr.is_null());
        unsafe { free_scan_metadata_arrow_result(ptr) };

        // Subsequent calls return null (exhausted)
        let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
        assert!(ptr.is_null());
        let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
        assert!(ptr.is_null());

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn arrow_data_round_trips_with_correct_schema() {
        let (engine, snapshot, scan, iter) = setup_scan_iter(vec![
            TestAction::Metadata,
            TestAction::Add("file1.parquet".into()),
        ])
        .await;

        let iter_ref = unsafe { iter.as_ref() };
        let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
        assert!(!ptr.is_null());

        let (batch, sv, _transforms) = unsafe { import_arrow_result(ptr) };

        // The batch includes all log entries (commitInfo, protocol, metadata, add) but only
        // the add file row is selected. Verify schema columns match SCAN_ROW_SCHEMA.
        let batch_schema = batch.schema();
        assert!(batch_schema.field_with_name("path").is_ok());
        assert!(batch_schema.field_with_name("size").is_ok());
        assert!(batch_schema.field_with_name("modificationTime").is_ok());
        assert!(batch_schema.field_with_name("stats").is_ok());
        assert!(batch_schema.field_with_name("deletionVector").is_ok());
        assert!(batch_schema.field_with_name("fileConstantValues").is_ok());
        assert!(batch_schema.field_with_name("stats_parsed").is_err());
        assert!(
            batch_schema
                .field_with_name("partitionValues_parsed")
                .is_err()
        );

        // Selection vector length matches batch rows; exactly 1 row selected (the add file)
        assert_eq!(sv.len(), batch.num_rows());
        assert_eq!(sv.iter().filter(|&&v| v).count(), 1);

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::json_only(FfiStatsOptions::JsonOnly, false, true)]
    #[case::all_struct(FfiStatsOptions::AllStruct, true, true)]
    #[case::all(FfiStatsOptions::All, true, true)]
    #[case::none(FfiStatsOptions::None, false, false)]
    #[tokio::test]
    async fn stats_options_control_arrow_metadata(
        #[case] options: FfiStatsOptions,
        #[case] expect_parsed: bool,
        #[case] expect_json: bool,
    ) {
        let (engine, snapshot) = setup_snapshot(actions_to_string(vec![
            TestAction::Metadata,
            TestAction::Add("file1.parquet".into()),
        ]))
        .await
        .unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(scan_builder_with_stats(
                builder,
                engine.shallow_copy(),
                &options,
            ))
        };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        let iter = unsafe {
            ok_or_panic(scan_metadata_iter_init(
                engine.shallow_copy(),
                scan.shallow_copy(),
            ))
        };

        let ptr = scan_metadata_next_arrow_impl(unsafe { iter.as_ref() }).unwrap();
        assert!(!ptr.is_null());
        let (batch, selection_vector, _transforms) = unsafe { import_arrow_result(ptr) };
        let row = only_selected_row(&selection_vector);

        // Verify schema columns match SCAN_ROW_SCHEMA.
        let schema = batch.schema();
        assert!(schema.field_with_name("stats").is_ok());
        assert_eq!(
            schema.field_with_name("stats_parsed").is_ok(),
            expect_parsed
        );

        // Verify stats JSON is present if requested.
        let stats_json = test_utils::get_column!(batch, "stats", StringArray);
        assert_eq!(!stats_json.is_null(row), expect_json);

        // Verify stats_parsed is present if requested.
        let stats = batch.column_by_name("stats_parsed");
        assert_eq!(stats.is_some(), expect_parsed);
        if let Some(stats) = stats {
            let stats = stats.as_any().downcast_ref::<StructArray>().unwrap();
            assert!(!stats.is_null(row));

            let num_records = test_utils::get_column!(stats, "numRecords", Int64Array);
            let min_values = test_utils::get_column!(stats, "minValues", StructArray);
            let max_values = test_utils::get_column!(stats, "maxValues", StructArray);
            let min_id = test_utils::get_column!(min_values, "id", Int32Array);
            let max_id = test_utils::get_column!(max_values, "id", Int32Array);

            assert_eq!(num_records.value(row), 2);
            assert_eq!(min_id.value(row), 1);
            assert_eq!(max_id.value(row), 3);
        }

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::string_map_only(FfiPartitionValuesOptions::StringMapOnly, false)]
    #[case::with_struct(FfiPartitionValuesOptions::WithStruct, true)]
    #[tokio::test]
    async fn partition_values_options_control_arrow_metadata(
        #[case] options: FfiPartitionValuesOptions,
        #[case] expect_parsed: bool,
    ) {
        let actions = format!(
            "{}\n{}",
            test_utils::METADATA_WITH_PARTITION_COLS,
            r#"{"add":{"path":"val=a/file1.parquet","partitionValues":{"val":"a"},"size":262,"modificationTime":1587968586000,"dataChange":true}}"#
        );
        let (engine, snapshot) = setup_snapshot(actions).await.unwrap();
        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let builder = unsafe { scan_builder_with_partition_values(builder, options) };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        let iter = unsafe {
            ok_or_panic(scan_metadata_iter_init(
                engine.shallow_copy(),
                scan.shallow_copy(),
            ))
        };

        let ptr = scan_metadata_next_arrow_impl(unsafe { iter.as_ref() }).unwrap();
        assert!(!ptr.is_null());
        let (batch, selection_vector, _transforms) = unsafe { import_arrow_result(ptr) };
        let row = only_selected_row(&selection_vector);

        // Verify schema columns match SCAN_ROW_SCHEMA.
        let schema = batch.schema();
        assert!(schema.field_with_name("fileConstantValues").is_ok());
        assert_eq!(
            schema.field_with_name("partitionValues_parsed").is_ok(),
            expect_parsed
        );

        // Verify partitionValues_parsed is present if requested.
        let partition_values = batch.column_by_name("partitionValues_parsed");
        assert_eq!(partition_values.is_some(), expect_parsed);
        if let Some(partition_values) = partition_values {
            let partition_values = partition_values
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert!(!partition_values.is_null(row));
            let val = test_utils::get_column!(partition_values, "val", StringArray);
            assert_eq!(val.value(row), "a");
        }

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn multiple_add_files_all_selected() {
        let (engine, snapshot, scan, iter) = setup_scan_iter(vec![
            TestAction::Metadata,
            TestAction::Add("a.parquet".into()),
            TestAction::Add("b.parquet".into()),
            TestAction::Add("c.parquet".into()),
        ])
        .await;

        let iter_ref = unsafe { iter.as_ref() };
        let mut total_selected = 0usize;

        loop {
            let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
            if ptr.is_null() {
                break;
            }
            let (batch, sv, _transforms) = unsafe { import_arrow_result(ptr) };
            assert_eq!(sv.len(), batch.num_rows());
            total_selected += sv.iter().filter(|&&v| v).count();
        }

        assert_eq!(total_selected, 3, "3 add files -> 3 selected rows");

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn empty_table_returns_null_immediately() {
        let (engine, snapshot, scan, iter) = setup_scan_iter(vec![TestAction::Metadata]).await;

        let iter_ref = unsafe { iter.as_ref() };
        let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
        assert!(ptr.is_null(), "table with no data files -> immediate null");

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn simple_table_has_no_transforms() {
        let (engine, snapshot, scan, iter) = setup_scan_iter(vec![
            TestAction::Metadata,
            TestAction::Add("file1.parquet".into()),
        ])
        .await;

        let iter_ref = unsafe { iter.as_ref() };
        let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
        assert!(!ptr.is_null());

        let (_batch, _sv, transforms) = unsafe { import_arrow_result(ptr) };

        // Simple table (no partitions, no column mapping) has an empty transforms vec.
        // get_transform_for_row returns None for any row index.
        assert!(transforms.transforms.is_empty());
        let result = unsafe { get_transform_for_row(0, &transforms) };
        assert!(matches!(result, crate::OptionalValue::None));

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn partitioned_table_has_transforms() {
        let (engine, snapshot) = setup_snapshot(test_utils::actions_to_string_partitioned(vec![
            TestAction::Metadata,
            TestAction::Add("val=a/file1.parquet".into()),
        ]))
        .await
        .unwrap();

        let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
        let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
        let iter = unsafe {
            ok_or_panic(scan_metadata_iter_init(
                engine.shallow_copy(),
                scan.shallow_copy(),
            ))
        };

        let iter_ref = unsafe { iter.as_ref() };
        let ptr = scan_metadata_next_arrow_impl(iter_ref).unwrap();
        assert!(!ptr.is_null());

        let (batch, sv, transforms) = unsafe { import_arrow_result(ptr) };

        // Partitioned table produces per-row transforms. The transforms vec has one
        // entry per batch row. Selected (add-file) rows should have Some transform.
        assert_eq!(transforms.transforms.len(), batch.num_rows());
        for (i, &selected) in sv.iter().enumerate() {
            let result = unsafe { get_transform_for_row(i, &transforms) };
            if selected {
                // get_transform_for_row clones the Arc into a Handle; must free it
                match result {
                    crate::OptionalValue::Some(handle) => unsafe { handle.drop_handle() },
                    crate::OptionalValue::None => {
                        panic!("selected row {i} should have a transform for partitioned table")
                    }
                }
            }
        }

        unsafe {
            free_scan_metadata_iter(iter);
            free_scan(scan);
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[test]
    fn free_null_is_safe() {
        unsafe { free_scan_metadata_arrow_result(std::ptr::null_mut()) };
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ptr::NonNull;
    use std::sync::Arc;

    use delta_kernel::actions::deletion_vector::{
        DeletionVectorDescriptor, DeletionVectorStorageType,
    };
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::engine::CountingEngine;
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::engine::sync::SyncEngine;
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::last_checkpoint_hint::LastCheckpointHint;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::scan::state::DvInfo;
    use delta_kernel::schema::{MetadataKey, MetadataValue};
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::snapshot::{
        PublicationWatermark, Snapshot, SnapshotHint, SnapshotHintFreshness,
    };
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::{Engine, FileMeta, LogPath};
    use rstest::rstest;
    use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
    #[cfg(feature = "declarative-plans")]
    use url::Url;

    #[cfg(feature = "declarative-plans")]
    use super::{
        FfiScanMetadataReplayBase, FfiScanMetadataReplayBaseKind,
        snapshot_scan_metadata_replay_base,
    };
    use super::{cardinality_from_dv, row_indexes_from_dv, selection_vector_from_dv};
    use crate::error::allocation::{DeltaErrorInfo, KernelErrorInfo};
    use crate::error::{ErrorAllocators, ExternResult, FFIKernelError};
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains, ok_or_panic,
    };
    #[cfg(feature = "declarative-plans")]
    use crate::free_snapshot;
    use crate::{
        KernelStringSlice, NullableCvoid, OptionalValue, TryFromStringSlice, engine_to_handle,
        free_engine, kernel_string_slice,
    };

    struct CapturedDelta {
        condition: String,
        sql_state: Option<String>,
        parameters: Vec<(String, String)>,
    }

    unsafe extern "C" fn capture_scan_delta(
        _: *mut std::ffi::c_void,
        info: *const DeltaErrorInfo,
    ) -> *mut std::ffi::c_void {
        let info = unsafe { &*info };
        let captured = CapturedDelta {
            condition: unsafe { info.condition.try_to_string().unwrap() },
            sql_state: match &info.sql_state {
                OptionalValue::Some(value) => Some(unsafe { value.try_to_string().unwrap() }),
                OptionalValue::None => None,
            },
            parameters: unsafe { info.parameters.try_as_slice().unwrap() }
                .iter()
                .map(|entry| unsafe {
                    (
                        entry.key.try_to_string().unwrap(),
                        entry.value.try_to_string().unwrap(),
                    )
                })
                .collect(),
        };
        Box::into_raw(Box::new(captured)).cast()
    }

    unsafe extern "C" fn capture_scan_kernel(
        _: *mut std::ffi::c_void,
        _: *const KernelErrorInfo,
    ) -> *mut std::ffi::c_void {
        Box::into_raw(Box::new(CapturedDelta {
            condition: "KERNEL".into(),
            sql_state: None,
            parameters: vec![],
        }))
        .cast()
    }

    #[cfg(feature = "declarative-plans")]
    fn replay_base_snapshot_handles(
        checkpoint: bool,
    ) -> (
        crate::handle::Handle<crate::SharedSnapshot>,
        crate::handle::Handle<crate::SharedExternEngine>,
    ) {
        let schema = r#"{"type":"struct","fields":[]}"#;
        let filename = "00000000000000000000.checkpoint.11111111-1111-1111-1111-111111111111.json";
        let path = if checkpoint {
            filename
        } else {
            "00000000000000000000.json"
        };
        let last_checkpoint = checkpoint.then(|| {
            serde_json::from_value::<LastCheckpointHint>(serde_json::json!({
                "version": 0,
                "size": 7,
                "v2Checkpoint": {
                    "path": filename,
                    "sidecarFiles": [],
                    "nonFileActions": [{ "checkpointMetadata": {
                        "version": 0, "tags": { "sidecarFileSchema": schema }
                    } }]
                }
            }))
            .unwrap()
        });
        let hint = SnapshotHint::try_new(
            "memory:///scan-replay-base/",
            0,
            PublicationWatermark::PublishedThrough(0),
            vec![
                LogPath::try_new(FileMeta {
                    location: Url::parse(&format!("memory:///scan-replay-base/_delta_log/{path}"))
                        .unwrap(),
                    last_modified: 11,
                    size: 17,
                })
                .unwrap(),
            ],
            serde_json::from_value(
                serde_json::json!({ "minReaderVersion": 1, "minWriterVersion": 2 }),
            )
            .unwrap(),
            serde_json::from_value(serde_json::json!({
                "id": "scan-replay-base",
                "format": { "provider": "parquet", "options": {} },
                "schemaString": schema,
                "partitionColumns": [],
                "configuration": {}
            }))
            .unwrap(),
            last_checkpoint,
            None,
            SnapshotHintFreshness::Unverified,
            None,
        )
        .unwrap();
        let engine: Arc<dyn Engine> =
            Arc::new(CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory())));
        let snapshot = Snapshot::builder_for("memory:///scan-replay-base/")
            .with_snapshot_hint(hint)
            .build(engine.as_ref())
            .unwrap();
        (
            snapshot.into(),
            engine_to_handle(engine, TEST_ERROR_ALLOCATORS),
        )
    }

    #[cfg(feature = "declarative-plans")]
    #[test]
    fn replay_base_signal_reports_each_kind_over_ffi() {
        let (snapshot, engine) = replay_base_snapshot_handles(false);
        assert_eq!(
            ok_or_panic(unsafe {
                snapshot_scan_metadata_replay_base(snapshot.shallow_copy(), engine.shallow_copy())
            }),
            FfiScanMetadataReplayBase {
                kind: FfiScanMetadataReplayBaseKind::LogOnly,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            }
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }

        let (snapshot, engine) = replay_base_snapshot_handles(true);
        assert_eq!(
            ok_or_panic(unsafe {
                snapshot_scan_metadata_replay_base(snapshot.shallow_copy(), engine.shallow_copy())
            }),
            FfiScanMetadataReplayBase {
                kind: FfiScanMetadataReplayBaseKind::Checkpoint,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            }
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }

        let table_path = std::fs::canonicalize("../kernel/tests/data/crc-full/").unwrap();
        let table_root = Url::from_directory_path(&table_path).unwrap();
        let load_engine: Arc<dyn Engine> =
            Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
        let snapshot = Snapshot::builder_for(table_root)
            .build(load_engine.as_ref())
            .unwrap();
        let snapshot: crate::handle::Handle<crate::SharedSnapshot> = snapshot.into();
        let no_io_engine: Arc<dyn Engine> =
            Arc::new(CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory())));
        let engine = engine_to_handle(no_io_engine, TEST_ERROR_ALLOCATORS);
        assert_eq!(
            ok_or_panic(unsafe {
                snapshot_scan_metadata_replay_base(snapshot.shallow_copy(), engine.shallow_copy())
            }),
            FfiScanMetadataReplayBase {
                kind: FfiScanMetadataReplayBaseKind::CrcWithAllFiles,
                crc_version: OptionalValue::Some(0),
                tail_commit_count: OptionalValue::Some(0),
            }
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::size("DELTA_DELETION_VECTOR_SIZE_MISMATCH", 0)]
    #[case::checksum("DELTA_DELETION_VECTOR_CHECKSUM_MISMATCH", 1)]
    fn dv_delta_errors_reach_ffi(
        #[case] condition: &str,
        #[case] failure: u8,
        #[values(false, true)] row_indexes: bool,
    ) {
        // GIVEN: a DV with corrupted size or checksum and callbacks that capture its FFI error
        // metadata.
        let directory = tempfile::tempdir().unwrap();
        let root = url::Url::from_directory_path(directory.path()).unwrap();
        let descriptor = DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedRelative,
            path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".into(),
            offset: Some(1),
            size_in_bytes: 36,
            cardinality: 2,
        };
        let path = descriptor.absolute_path(&root).unwrap().unwrap();
        let mut bytes = std::fs::read(
            "../kernel/tests/data/table-with-dv-small/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
        ).unwrap();
        if failure == 0 {
            bytes[1..5].copy_from_slice(&99_u32.to_be_bytes());
        } else {
            bytes[41] ^= 1;
        }
        std::fs::write(path.to_file_path().unwrap(), bytes).unwrap();
        let allocators = ErrorAllocators {
            allocate_delta_error: capture_scan_delta,
            allocate_kernel_error: capture_scan_kernel,
            ..TEST_ERROR_ALLOCATORS
        };
        let engine = engine_to_handle(
            Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build()),
            allocators,
        );
        let info = DvInfo::from(descriptor);
        let root_string = root.as_str();
        // WHEN: the connector requests row indexes or a selection vector through FFI.
        let error = if row_indexes {
            match unsafe {
                row_indexes_from_dv(
                    &info,
                    engine.shallow_copy(),
                    kernel_string_slice!(root_string),
                )
            } {
                ExternResult::Err(error) => error,
                _ => panic!("expected row-index failure"),
            }
        } else {
            match unsafe {
                selection_vector_from_dv(
                    &info,
                    engine.shallow_copy(),
                    kernel_string_slice!(root_string),
                )
            } {
                ExternResult::Err(error) => error,
                _ => panic!("expected selection failure"),
            }
        };
        // THEN: the Delta callback receives the expected condition, SQLSTATE, and parameters.
        let error = unsafe { Box::from_raw(error.cast::<CapturedDelta>()) };
        assert_eq!(error.condition, condition);
        assert_eq!(
            error.sql_state.as_deref(),
            Some(if failure == 2 { "42K03" } else { "XXKDS" })
        );
        assert_eq!(
            error.parameters,
            if failure == 2 {
                vec![("path".into(), path.to_string())]
            } else {
                vec![]
            }
        );
        unsafe { free_engine(engine) };
    }

    #[rstest]
    #[case::absent(None, Ok(None))]
    #[case::empty(Some(0), Ok(Some(0)))]
    #[case::present(Some(2), Ok(Some(2)))]
    #[case::maximum(Some(i64::MAX), Ok(Some(i64::MAX as u64)))]
    #[case::negative(Some(-1), Err("cardinality must be non-negative"))]
    #[case::minimum(Some(i64::MIN), Err("cardinality must be non-negative"))]
    fn test_cardinality_from_dv(
        #[case] cardinality: Option<i64>,
        #[case] expected: Result<Option<u64>, &str>,
    ) {
        let dv_info: DvInfo = cardinality
            .map(|cardinality| {
                DeletionVectorDescriptor {
                    storage_type: DeletionVectorStorageType::Inline,
                    path_or_inline_dv: String::new(),
                    offset: None,
                    size_in_bytes: 0,
                    cardinality,
                }
                .into()
            })
            .unwrap_or_default();

        let result = unsafe { cardinality_from_dv(&dv_info, &TEST_ERROR_ALLOCATORS) };
        match expected {
            Ok(expected) => assert_eq!(ok_or_panic(result), OptionalValue::from(expected)),
            Err(message) => assert_extern_result_error_contains(
                result,
                FFIKernelError::DeletionVectorError,
                message,
            ),
        }
    }

    extern "C" fn visit_entry(
        engine_context: NullableCvoid,
        key: KernelStringSlice,
        value: KernelStringSlice,
    ) {
        let map_ptr: *mut HashMap<String, String> = engine_context.unwrap().as_ptr().cast();
        let key = unsafe { String::try_from_slice(&key).unwrap() };
        let value = unsafe { String::try_from_slice(&value).unwrap() };
        unsafe {
            (*map_ptr).insert(key, value);
        }
    }

    #[test]
    fn visit_string_map() {
        let test_map: HashMap<String, String> = HashMap::from([
            ("A".into(), "B".into()),
            ("C".into(), "D".into()),
            ("E".into(), "F".into()),
            ("G".into(), "H".into()),
        ]);
        let cmap: super::CStringMap = test_map.clone().into();
        let context_map: Box<HashMap<String, String>> = Box::default();
        let map_ptr: *mut HashMap<String, String> = Box::into_raw(context_map);
        unsafe {
            let ptr = NonNull::new_unchecked(map_ptr.cast());
            super::visit_string_map(&cmap, Some(ptr), visit_entry);
        }
        let final_map: HashMap<String, String> = *unsafe { Box::from_raw(map_ptr) };
        assert_eq!(test_map, final_map);
    }

    #[cfg(feature = "declarative-plans")]
    mod declarative_metadata_plan {
        use std::ffi::c_void;

        use delta_kernel::plans::proto::operation as proto_op;
        use prost::Message as _;
        use test_utils::{TestAction, actions_to_string};

        use super::super::{
            EnginePredicate, free_scan, scan_builder, scan_builder_build,
            scan_builder_with_predicate, scan_declarative_metadata_plan,
        };
        use crate::error::EngineExecResult;
        use crate::expressions::kernel_visitor::{
            KernelExpressionVisitorState, visit_expression_literal_bool,
        };
        use crate::ffi_test_utils::{TEST_ERROR_ALLOCATORS, ok_or_panic, setup_snapshot};
        use crate::handle::Handle;
        use crate::plans::result::CPlanResult;
        use crate::plans::{FfiPlanExecutorCapabilities, get_plan_based_engine, get_plan_executor};
        use crate::{
            KernelBytesSlice, NullableCvoid, OptionalValue, SharedExternEngine, free_engine,
            free_snapshot,
        };

        extern "C" fn visit_false(
            _predicate: *mut c_void,
            state: &mut KernelExpressionVisitorState,
        ) -> usize {
            visit_expression_literal_bool(state, false)
        }

        extern "C" fn unreachable_executor(
            _context: NullableCvoid,
            _plan_proto: KernelBytesSlice,
            _out: *mut EngineExecResult<CPlanResult>,
        ) {
            unreachable!("plan executor does not run: these tables have no checkpoint");
        }

        /// Wrap a fallback engine in a `PlanBasedEngine` so it exposes a `PlanExecutor`.
        unsafe fn plan_based_engine(
            fallback: &Handle<SharedExternEngine>,
        ) -> Handle<SharedExternEngine> {
            let executor = unsafe {
                get_plan_executor(
                    None,
                    unreachable_executor,
                    FfiPlanExecutorCapabilities::Full,
                )
            };
            unsafe {
                get_plan_based_engine(
                    executor,
                    OptionalValue::Some(fallback.shallow_copy()),
                    &TEST_ERROR_ALLOCATORS,
                )
            }
        }

        #[tokio::test]
        async fn returns_query_plan_bytes() {
            let (engine, snapshot) = setup_snapshot(actions_to_string(vec![
                TestAction::Metadata,
                TestAction::Add("part-1.parquet".to_string()),
            ]))
            .await
            .unwrap();

            let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
            let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
            let plan_engine = unsafe { plan_based_engine(&engine) };

            let bytes = match ok_or_panic(unsafe {
                scan_declarative_metadata_plan(scan.shallow_copy(), plan_engine.shallow_copy())
            }) {
                OptionalValue::Some(bytes) => unsafe { bytes.into_vec() },
                OptionalValue::None => panic!("expected a plan for a scan with no static skip"),
            };

            let op = proto_op::Operation::decode(bytes.as_slice()).expect("decode succeeds");
            assert!(
                matches!(op.op, Some(proto_op::operation::Op::QueryPlan(_))),
                "expected a QueryPlan operation",
            );

            unsafe { free_scan(scan) };
            unsafe { free_snapshot(snapshot) };
            unsafe { free_engine(plan_engine) };
            unsafe { free_engine(engine) };
        }

        #[tokio::test]
        async fn returns_none_when_statically_skipped() {
            let (engine, snapshot) = setup_snapshot(actions_to_string(vec![
                TestAction::Metadata,
                TestAction::Add("part-1.parquet".to_string()),
            ]))
            .await
            .unwrap();

            let builder = unsafe { scan_builder(snapshot.shallow_copy()) };
            let mut predicate = EnginePredicate {
                predicate: std::ptr::null_mut(),
                visitor: visit_false,
            };
            let builder = unsafe {
                ok_or_panic(scan_builder_with_predicate(
                    builder,
                    engine.shallow_copy(),
                    &mut predicate,
                ))
            };
            let scan = unsafe { ok_or_panic(scan_builder_build(builder, engine.shallow_copy())) };
            let plan_engine = unsafe { plan_based_engine(&engine) };

            let result = unsafe {
                scan_declarative_metadata_plan(scan.shallow_copy(), plan_engine.shallow_copy())
            };
            assert!(
                matches!(ok_or_panic(result), OptionalValue::None),
                "expected None for a statically-skipped scan",
            );

            unsafe { free_scan(scan) };
            unsafe { free_snapshot(snapshot) };
            unsafe { free_engine(plan_engine) };
            unsafe { free_engine(engine) };
        }
    }

    extern "C" fn visit_metadata_entry(
        engine_context: NullableCvoid,
        key: KernelStringSlice,
        kind: super::CMetadataValueKind,
        value: KernelStringSlice,
    ) {
        let map_ptr: *mut HashMap<String, (super::CMetadataValueKind, String)> =
            engine_context.unwrap().as_ptr().cast();
        let key = unsafe { String::try_from_slice(&key).unwrap() };
        let value = unsafe { String::try_from_slice(&value).unwrap() };
        unsafe {
            (*map_ptr).insert(key, (kind, value));
        }
    }

    #[test]
    fn visit_metadata_map_maps_kind_and_renders_each_variant() {
        use super::CMetadataValueKind::*;

        // `Number` is i64-only, so a JSON number with a fractional part lands in `Other` -- cover
        // both so the "parse as i64" contract for `MetadataNumber` stays honest.
        let test_map: HashMap<MetadataKey, MetadataValue> = HashMap::from([
            ("num".into(), MetadataValue::Number(-7)),
            ("str".into(), MetadataValue::String("hi".into())),
            ("bool".into(), MetadataValue::Boolean(true)),
            (
                "obj".into(),
                MetadataValue::Other(serde_json::json!({"a": 1})),
            ),
            ("float".into(), MetadataValue::Other(serde_json::json!(1.5))),
        ]);
        let cmap: super::CMetadataMap = test_map.into();

        let ctx: Box<HashMap<String, (super::CMetadataValueKind, String)>> = Box::default();
        let ctx_ptr = Box::into_raw(ctx);
        unsafe {
            let ptr = NonNull::new_unchecked(ctx_ptr.cast());
            super::visit_metadata_map(&cmap, Some(ptr), visit_metadata_entry);
        }
        let out = *unsafe { Box::from_raw(ctx_ptr) };

        assert_eq!(out["num"], (MetadataNumber, "-7".to_string()));
        assert_eq!(out["str"], (MetadataString, "hi".to_string()));
        assert_eq!(out["bool"], (MetadataBoolean, "true".to_string()));
        assert_eq!(out["obj"], (MetadataJson, "{\"a\":1}".to_string()));
        assert_eq!(out["float"], (MetadataJson, "1.5".to_string()));
    }

    #[test]
    fn visit_metadata_map_empty_never_invokes_callback() {
        let cmap = super::CMetadataMap::default();
        let ctx: Box<HashMap<String, (super::CMetadataValueKind, String)>> = Box::default();
        let ctx_ptr = Box::into_raw(ctx);
        unsafe {
            let ptr = NonNull::new_unchecked(ctx_ptr.cast());
            super::visit_metadata_map(&cmap, Some(ptr), visit_metadata_entry);
        }
        let out = *unsafe { Box::from_raw(ctx_ptr) };
        assert!(out.is_empty());
    }

    #[test]
    fn metadata_value_kind_discriminants_are_stable() {
        // These integers are the FFI ABI contract -- C consumers switch on them. Reordering the
        // enum silently renumbers, so pin them here.
        use super::CMetadataValueKind::*;
        assert_eq!(MetadataNumber as i32, 0);
        assert_eq!(MetadataString as i32, 1);
        assert_eq!(MetadataBoolean as i32, 2);
        assert_eq!(MetadataJson as i32, 3);
    }
}
