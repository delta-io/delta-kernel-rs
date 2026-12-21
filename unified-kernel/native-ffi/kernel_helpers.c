/*
 * C shim for Unified Kernel's Java bindings.
 *
 * Why this file exists
 * --------------------
 * The kernel C ABI returns `ExternResult*` structs (16+ bytes: tag + body) by value.
 * Under SystemV x86_64 these are returned in two integer registers (RAX:RDX) per
 * Sec. 3.2.3 of the AMD64 ABI. FFI 2.2.16's struct-return marshalling
 * (StructByReferenceFromNativeConverter) treats every struct return as a single
 * 8-byte pointer pulled from RAX, ignoring RDX entirely. When the kernel writes
 * tag=TAG_OK=0 into the lower bits of RAX, FFI sees a NULL pointer and returns
 * Java null; when it writes TAG_ERR=1 it interprets the tag bits as a pointer
 * address and crashes on access. There is no LibraryOption / annotation in
 * FFI 2.2.x that opts into multi-register struct returns.
 *
 * This shim wraps each ExternResult-returning kernel symbol with an
 * `void kernel_<symbol>(args..., ExternResult* out)` thunk that converts the by-value
 * return into a caller-allocated output parameter -- a pattern FFI handles fine
 * via the @Out annotation on a pre-allocated Struct argument.
 *
 * From unified-kernel/, run ./build-native.sh to generate the Rust kernel's C header,
 * compile this shim, and run the C ABI checks.
 *
 * The runtime loader (delta.io.unified.internal.ffi.FfiRuntime) loads BOTH this shim and the
 * kernel library; the kernel symbols are resolved at link time so callers of
 * libkernel_helpers.so get them transitively.
 *
 * Type declarations
 * -----------------
 * Kernel-owned ABI types and functions come directly from delta_kernel_ffi.h.
 * The declarations below are limited to FFI-specific flattened adapters and
 * callback trampolines.
 */

#include "kernel_helpers.h"

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

#include "delta_kernel_ffi.h"


/* Kernel-owned C types and function declarations come from the cbindgen header.
 * This file only defines the FFI-specific adapter types used by its trampolines. */

/* Rust passes FrameEvent by value, which the Java FFI cannot marshal reliably. Flatten it
 * before invoking Java. */
static _Atomic(FlattenedFrameEventFn) frame_event_callback = NULL;

static void frame_event_trampoline(FrameEvent event) {
  FlattenedFrameEventFn callback = atomic_load(&frame_event_callback);
  if (callback == NULL) {
    return;
  }
  switch (event.tag) {
    case FrameEventOPEN:
      callback(0, event.open.span_id, event.open.name.ptr, event.open.name.len);
      return;
    case FrameEventCLOSE:
      callback(1, event.close.span_id, NULL, 0);
      return;
  }
}

bool kernel_enable_frame_reporting(FlattenedFrameEventFn callback) {
  if (callback == NULL) {
    return false;
  }
  FlattenedFrameEventFn expected = NULL;
  if (!atomic_compare_exchange_strong(&frame_event_callback, &expected, callback)) {
    return false;
  }
  if (!enable_frame_reporting(frame_event_trampoline)) {
    atomic_store(&frame_event_callback, NULL);
    return false;
  }
  return true;
}

/* Event is passed by value, which JNR cannot marshal. All strings remain borrowed until
 * the callback returns; the receiver must copy any bytes it retains. */
static _Atomic(FlattenedLogEventFn) log_callback = NULL;

static void log_event_trampoline(Event event) {
  FlattenedLogEventFn callback = atomic_load(&log_callback);
  if (callback != NULL) {
    callback(event.level, event.message.ptr, event.message.len, event.target.ptr, event.target.len,
             event.line, event.file.ptr, event.file.len);
  }
}

/* Install once: the Java callback must remain reachable for the loaded library's lifetime. */
bool kernel_enable_event_tracing(FlattenedLogEventFn callback, int32_t max_level) {
  if (callback == NULL || max_level < ERROR || max_level > TRACE) {
    return false;
  }
  FlattenedLogEventFn expected = NULL;
  if (!atomic_compare_exchange_strong(&log_callback, &expected, callback)) {
    return false;
  }
  if (!enable_event_tracing(log_event_trampoline, (Level)max_level)) {
    atomic_store(&log_callback, NULL);
    return false;
  }
  return true;
}

/* === Declarative metadata-scan plan (scan_declarative_metadata_plan) =======
 *
 * scan_declarative_metadata_plan builds the declarative metadata-scan Plan for a
 * scan and returns it as proto-serialized Operation bytes. It returns
 * ExternResult<OptionalValue<KernelOwnedBytes>> by value -- a nested tagged
 * struct FFI cannot marshal as a return -- so the thunk flattens it into a plain
 * @Out struct. free_kernel_bytes takes KernelOwnedBytes by value; the FFI thunk
 * kernel_free_kernel_bytes takes a flat (ptr, len) pair. */

/* Flattened result the FFI @Out struct maps 1:1 (Signed32 + Signed32 + Pointer +
 * Unsigned64):
 *   result_tag:   0 = ok, 1 = err
 *   optional_tag: on ok, 0 = Some, 1 = None (set to None on err; unused there)
 *   ptr:          ok+Some -> plan bytes; err -> opaque error pointer; else NULL
 *   len:          ok+Some -> byte length; else 0 */
typedef struct {
  int32_t result_tag;
  int32_t optional_tag;
  void* ptr;
  uintptr_t len;
} ScanPlanResult;
_Static_assert(sizeof(ScanPlanResult) == 24, "ScanPlanResult ABI drift");
_Static_assert(offsetof(ScanPlanResult, result_tag) == 0, "ScanPlanResult.result_tag ABI drift");
_Static_assert(offsetof(ScanPlanResult, optional_tag) == 4,
               "ScanPlanResult.optional_tag ABI drift");
_Static_assert(offsetof(ScanPlanResult, ptr) == 8, "ScanPlanResult.ptr ABI drift");
_Static_assert(offsetof(ScanPlanResult, len) == 16, "ScanPlanResult.len ABI drift");

void kernel_scan_declarative_metadata_plan(void* scan, void* engine, ScanPlanResult* out) {
  ExternResultOptionalValueKernelOwnedBytes r = scan_declarative_metadata_plan(scan, engine);
  out->result_tag = r.tag;
  if (r.tag == 0) { /* ok */
    out->optional_tag = r.ok.tag;
    if (r.ok.tag == 0) { /* Some */
      out->ptr = r.ok.some.ptr;
      out->len = r.ok.some.len;
    } else { /* None */
      out->ptr = NULL;
      out->len = 0;
    }
  } else { /* err */
    out->optional_tag = 1;
    out->ptr = r.err;
    out->len = 0;
  }
}

void kernel_free_kernel_bytes(void* ptr, uintptr_t len) {
  KernelOwnedBytes bytes = {ptr, len};
  free_kernel_bytes(bytes);
}

/* === FFI-friendly out-parameter wrappers ================================== */

void kernel_get_default_engine(const char* path_ptr, uintptr_t path_len, const ErrorAllocators* err,
                               ExternResultHandleSharedExternEngine* out) {
  KernelStringSlice path = {path_ptr, path_len};
  *out = get_default_engine(path, err);
}

void kernel_get_engine_builder(const char* path_ptr, uintptr_t path_len, const ErrorAllocators* err,
                               ExternResultHandleExclusiveEngineBuilder* out) {
  KernelStringSlice path = {path_ptr, path_len};
  *out = get_engine_builder(path, err);
}

void kernel_set_builder_option(void* builder, const char* key_ptr, uintptr_t key_len,
                               const char* value_ptr, uintptr_t value_len,
                               ExternResultHandleExclusiveEngineBuilder* out) {
  KernelStringSlice key = {key_ptr, key_len};
  KernelStringSlice value = {value_ptr, value_len};
  *out = builder_with_option(builder, key, value);
}

void kernel_engine_builder_build(void* builder, ExternResultHandleSharedExternEngine* out) {
  *out = builder_build(builder);
}

/* cbindgen leaves OptionCAuthHeaderCallback opaque. Bind the symbol through a
 * FFI-specific alias using its actual nullable-function-pointer ABI. */
typedef void (*CAuthHeaderCallback)(void* context, void* out,
                                    const ErrorAllocators* allocate_error);
extern ExternResultHandleExclusiveEngineBuilder kernel_kernel_builder_with_rest_object_store(
    HandleExclusiveEngineBuilder builder, const CRestEndpointConfig* endpoint_config,
    CAuthHeaderCallback callback, NullableCvoid context) __asm__("builder_with_rest_object_store");

/* endpoint_config is a caller-built CRestEndpointConfig (208 bytes). Static auth passes
 * NULL callback/context; dynamic auth passes a CAuthHeaderCallback and context. */
void kernel_set_builder_rest_object_store(void* builder, const void* endpoint_config,
                                          CAuthHeaderCallback callback, void* context,
                                          ExternResultHandleExclusiveEngineBuilder* out) {
  *out = kernel_kernel_builder_with_rest_object_store(
      builder, (const CRestEndpointConfig*)endpoint_config, callback, context);
}

void kernel_get_snapshot_builder(const char* path_ptr, uintptr_t path_len, void* engine,
                                 ExternResultHandleExclusiveSnapshotBuilder* out) {
  KernelStringSlice path = {path_ptr, path_len};
  *out = get_snapshot_builder(path, engine);
}

/* Borrow the ID; consume the builder on success and error. */
void kernel_snapshot_builder_with_correlation_id(HandleExclusiveSnapshotBuilder builder,
                                                 const char* id_ptr, uintptr_t id_len,
                                                 ExternResultHandleExclusiveSnapshotBuilder* out) {
  KernelStringSlice id = {id_ptr, id_len};
  *out = snapshot_builder_with_correlation_id(builder, id);
}

void kernel_snapshot_builder_build(void* builder, ExternResultHandleSharedSnapshot* out) {
  *out = snapshot_builder_build(builder);
}

/* Consumes builder and returns its replacement on success and error. The caller must pass one of
 * the checked FfiIncrementalReplay tags. */
void* kernel_snapshot_builder_with_incremental_crc_replay(void* builder, int32_t mode_tag,
                                                          uint64_t max_commits) {
  struct FfiIncrementalReplay mode = {
      .tag = (FfiIncrementalReplay_Tag)mode_tag,
  };
  if (mode.tag == FfiIncrementalReplayUpToCommits) {
    mode.up_to_commits = max_commits;
  }
  return snapshot_builder_with_incremental_crc_replay(builder, mode);
}

void kernel_snapshot_builder_set_log_tail(void* builder, const FfiLogPath* paths_ptr,
                                          uintptr_t paths_len,
                                          ExternResultHandleExclusiveSnapshotBuilder* out) {
  LogPathArray log_tail = {paths_ptr, paths_len};
  *out = snapshot_builder_with_log_tail(builder, log_tail);
}

void kernel_snapshot_builder_set_snapshot_hint(void* builder, const FfiSnapshotHint* hint,
                                               ExternResultHandleExclusiveSnapshotBuilder* out) {
  *out = snapshot_builder_with_snapshot_hint(builder, hint);
}

/* Borrows the snapshot and engine on success and error; callback slices are borrowed. */
void kernel_snapshot_to_snapshot_hint(void* snapshot, void* engine, void* context,
                                     SnapshotHintVisitor visitor, ExternResultbool* out) {
  *out = snapshot_to_snapshot_hint(snapshot, engine, context, visitor);
}

/* Borrows both handles; only Err owns an error returned through the engine. */
void kernel_snapshot_checkpoint_type(HandleSharedSnapshot snapshot, HandleSharedExternEngine engine,
                                     OptionalValueFfiSelectedCheckpointType* value,
                                     ExternResultbool* out) {
  ExternResultOptionalValueFfiSelectedCheckpointType result =
      snapshot_checkpoint_type(snapshot, engine);
  out->tag = (ExternResultbool_Tag)result.tag;
  if (result.tag == 0) {
    *value = result.ok;
    out->ok = true;
  } else {
    out->err = result.err;
  }
}

/* Both handles are borrowed on success and error. The result owns no native allocation on Ok. */
void kernel_snapshot_log_segment_stats(HandleSharedSnapshot snapshot,
                                       HandleSharedExternEngine engine,
                                       ExternResultFfiLogSegmentStats* out) {
  *out = snapshot_log_segment_stats(snapshot, engine);
}

void kernel_snapshot_timestamp(void* snapshot, void* engine, ExternResulti64* out) {
  *out = snapshot_timestamp(snapshot, engine);
}

void kernel_snapshot_row_tracking_high_water_mark_with_correlation_id(
    HandleSharedSnapshot snapshot, HandleSharedExternEngine engine, const char* correlation_id,
    uintptr_t correlation_id_len, ExternResulti64* out, int32_t* has_value) {
  ExternResultOptionalValuei64 res = snapshot_row_tracking_high_water_mark_with_correlation_id(
      snapshot, engine, (KernelStringSlice){correlation_id, correlation_id_len});
  if (res.tag != 0) { /* TAG_ERR */
    out->tag = (ExternResulti64_Tag)res.tag;
    out->err = res.err;
    *has_value = 0;
    return;
  }
  out->tag = 0;          /* TAG_OK */
  if (res.ok.tag == 0) { /* Some */
    *has_value = 1;
    out->ok = res.ok.some;
  } else { /* None */
    *has_value = 0;
    out->ok = 0;
  }
}

/* snapshot_file_stats reads the snapshot's already-resolved CRC, so it needs no
 * engine and performs no I/O. */
void kernel_snapshot_file_stats(void* snapshot, OptionalValueFfiFileStats* out) {
  *out = snapshot_file_stats(snapshot);
}

/* ----- visit_file_size_histogram trampoline -----
 *
 * The kernel callback receives three KernelI64Slice values by value and returns
 * OptionalValue<usize> by value. FFI supports neither convention, so flatten the
 * callback into pointer/length pairs and return the optional result through out parameters.
 */
typedef void (*FileSizeHistogramVisitorFn)(void* context, const int64_t* sorted_bin_boundaries,
                                           uintptr_t sorted_bin_boundaries_len,
                                           const int64_t* file_counts, uintptr_t file_counts_len,
                                           const int64_t* total_bytes, uintptr_t total_bytes_len);

typedef struct {
  FileSizeHistogramVisitorFn kernel_cb;
  void* kernel_ctx;
} FileSizeHistogramTrampolineCtx;

static void kernel_file_size_histogram_trampoline(void* context,
                                                  KernelI64Slice sorted_bin_boundaries,
                                                  KernelI64Slice file_counts,
                                                  KernelI64Slice total_bytes) {
  FileSizeHistogramTrampolineCtx* trampoline = (FileSizeHistogramTrampolineCtx*)context;
  trampoline->kernel_cb(trampoline->kernel_ctx, sorted_bin_boundaries.ptr,
                        sorted_bin_boundaries.len, file_counts.ptr, file_counts.len,
                        total_bytes.ptr, total_bytes.len);
}

void kernel_visit_file_size_histogram(void* snapshot, void* context,
                                      FileSizeHistogramVisitorFn visitor, int32_t* has_value,
                                      uintptr_t* num_bins) {
  FileSizeHistogramTrampolineCtx trampoline = {visitor, context};
  OptionalValueusize result =
      visit_file_size_histogram(snapshot, &trampoline, kernel_file_size_histogram_trampoline);
  *has_value = result.tag == 0;
  *num_bins = result.tag == 0 ? result.some : 0;
}

void kernel_get_domain_metadata(void* snapshot, const char* domain_ptr, uintptr_t domain_len,
                                void* engine, AllocateStringFn allocate_fn,
                                ExternResultNullableCvoid* out) {
  KernelStringSlice domain = {domain_ptr, domain_len};
  *out = get_domain_metadata(snapshot, domain, engine, allocate_fn);
}

typedef void (*DomainMetadataVisitor)(NullableCvoid engine_context, KernelStringSlice domain,
                                      KernelStringSlice configuration);

void kernel_visit_domain_metadata(void* snapshot, void* engine, void* engine_context,
                                  DomainMetadataVisitor visitor, const char* correlation_id,
                                  uintptr_t correlation_id_len, ExternResultbool* out) {
  *out = visit_domain_metadata_with_correlation_id(
      snapshot, engine, engine_context, visitor,
      (KernelStringSlice){correlation_id, correlation_id_len});
}

/* get_app_id_version returns ExternResult<OptionalValue<i64>> -- a nested
 * aggregate FFI cannot marshal. The thunk flattens it into a 16-byte
 * ExternResulti64 out-param plus a has_value flag:
 *   - ERR: out->tag=TAG_ERR, out->err=connector error pointer.
 *   - OK + None:  out->tag=TAG_OK, *has_value=0, out->ok=0.
 *   - OK + Some(v): out->tag=TAG_OK, *has_value=1, out->ok=v. */
void kernel_get_app_id_version(void* snapshot, const char* app_id_ptr, uintptr_t app_id_len,
                               void* engine, ExternResulti64* out, int32_t* has_value) {
  KernelStringSlice app_id = {app_id_ptr, app_id_len};
  ExternResultOptionalValuei64 res = get_app_id_version(snapshot, app_id, engine);
  if (res.tag != 0) { /* TAG_ERR */
    out->tag = (ExternResulti64_Tag)res.tag;
    out->err = res.err;
    *has_value = 0;
    return;
  }
  out->tag = 0; /* TAG_OK */
  /* OptionalValueI64: tag 0 = Some, tag 1 = None. */
  if (res.ok.tag == 0) {
    *has_value = 1;
    out->ok = res.ok.some;
  } else {
    *has_value = 0;
    out->ok = 0;
  }
}

/* The kernel takes the optional ratified version as OptionalValue<Version> and
 * the query selector as FfiHistoryCommitType, both by value. FFI marshals
 * neither aggregate cleanly, so the thunk takes a flat
 * (has_ratified, ratified_version) pair plus an int selector and rebuilds the
 * structs locally. */
void kernel_get_earliest_commit(void* engine, const char* log_root_ptr, uintptr_t log_root_len,
                                int32_t has_ratified, uint64_t ratified_version,
                                int32_t commit_type, ExternResultVersion* out) {
  KernelStringSlice log_root = {log_root_ptr, log_root_len};
  /* OptionalValueVersion: tag 0 = SomeVersion, tag 1 = NoneVersion. */
  OptionalValueVersion ratified;
  ratified.tag = has_ratified ? 0 : 1;
  ratified.some = has_ratified ? ratified_version : 0;
  *out = get_earliest_commit(engine, log_root, ratified, (FfiHistoryCommitType)commit_type);
}

void kernel_latest_version_as_of(void* snapshot, void* engine, int64_t timestamp,
                                 int32_t commit_type, ExternResultFfiCommitAt* out) {
  *out = latest_version_as_of(snapshot, engine, timestamp, (FfiHistoryCommitType)commit_type);
}

void kernel_first_version_after(void* snapshot, void* engine, int64_t timestamp,
                                int32_t commit_type, ExternResultFfiCommitAt* out) {
  *out = first_version_after(snapshot, engine, timestamp, (FfiHistoryCommitType)commit_type);
}

/* ----- visit_clustering_columns trampoline -----
 *
 * The kernel callback takes two KernelStringSlices by value (split into ptr/len
 * pairs) and the call returns ExternResult<OptionalValue<usize>> by value
 * (rewritten as an out-param), so this needs both shim patterns.
 *
 * Out-param layout, which keeps None and Some(0) distinct:
 *   - ERR:          out->tag=TAG_ERR, out->err=opaque error pointer, *has_value=0.
 *   - OK + None:    out->tag=TAG_OK, *has_value=0, out->ok=0.
 *   - OK + Some(n): out->tag=TAG_OK, *has_value=1, out->ok=n.
 */
typedef void (*ClusteringColumnFn)(void* ctx, const char* logical_ptr, uintptr_t logical_len,
                                   const char* physical_ptr, uintptr_t physical_len,
                                   uint8_t type_tag, uint8_t precision, uint8_t scale);

/* Bag passed through visit_clustering_columns' `engine_context` slot so the C
 * trampoline can rebuild the FFI-friendly callback invocation. */
typedef struct {
  ClusteringColumnFn kernel_cb;
  void* kernel_ctx;
} ClusteringTrampolineCtx;

static void kernel_clustering_column_trampoline(void* ctx, KernelStringSlice logical_column,
                                                KernelStringSlice physical_column,
                                                FfiTypeDescriptor type) {
  uint8_t precision = type.tag == FfiTypeDescriptorDecimal ? type.decimal.precision : 0;
  uint8_t scale = type.tag == FfiTypeDescriptorDecimal ? type.decimal.scale : 0;
  ClusteringTrampolineCtx* trampoline = (ClusteringTrampolineCtx*)ctx;
  trampoline->kernel_cb(trampoline->kernel_ctx, logical_column.ptr, logical_column.len,
                        physical_column.ptr, physical_column.len, (uint8_t)type.tag, precision, scale);
}

void kernel_visit_clustering_columns(void* snapshot, void* engine, void* kernel_ctx,
                                     ClusteringColumnFn kernel_cb, const char* correlation_id,
                                     uintptr_t correlation_id_len, ExternResulti64* out,
                                     int32_t* has_value) {
  ClusteringTrampolineCtx trampoline = {kernel_cb, kernel_ctx};
  ExternResultOptionalValueusize res = visit_clustering_columns_with_correlation_id(
      snapshot, engine, &trampoline, kernel_clustering_column_trampoline,
      (KernelStringSlice){correlation_id, correlation_id_len});
  *has_value = 0;
  out->tag = (ExternResulti64_Tag)res.tag;
  if (res.tag != 0) { /* TAG_ERR */
    out->err = res.err;
    return;
  }
  if (res.ok.tag == 0) { /* Some(count) */
    *has_value = 1;
    out->ok = (int64_t)res.ok.some;
  } else {
    out->ok = 0;
  }
}

/* ----- update_table_txn_visit_top_level_column_defaults trampoline -----
 *
 * The kernel callback takes two KernelStringSlices by value, which FFI cannot
 * marshal in a callback signature. The shim flattens them to ptr/len pairs and
 * rewrites the ExternResult<usize> return as an out-param.
 */
typedef void (*FlattenedColumnDefaultVisitor)(void* ctx, const char* name_ptr, uintptr_t name_len,
                                              const char* raw_sql_ptr, uintptr_t raw_sql_len);

typedef struct {
  FlattenedColumnDefaultVisitor kernel_cb;
  void* kernel_ctx;
} ColumnDefaultTrampolineCtx;

static void kernel_column_default_trampoline(void* ctx, KernelStringSlice name,
                                             KernelStringSlice raw_sql) {
  ColumnDefaultTrampolineCtx* trampoline = (ColumnDefaultTrampolineCtx*)ctx;
  trampoline->kernel_cb(trampoline->kernel_ctx, name.ptr, name.len, raw_sql.ptr, raw_sql.len);
}

void kernel_update_table_txn_visit_top_level_column_defaults(
    void* txn, void* engine, void* kernel_ctx, FlattenedColumnDefaultVisitor kernel_cb,
    ExternResultusize* out) {
  ColumnDefaultTrampolineCtx trampoline = {kernel_cb, kernel_ctx};
  *out = update_table_txn_visit_top_level_column_defaults(txn, engine, &trampoline,
                                                          kernel_column_default_trampoline);
}

/* ----- visit_schema trampoline + EngineSchemaVisitor synthesis -----
 *
 * Java sees two callbacks:
 *   long kernel_schema_alloc(long reserve);
 *   void kernel_schema_visit(int kind, long sibling, const char* name_ptr, uintptr_t name_len,
 *                         bool is_nullable, long child_list_id,
 *                         int precision, int scale, const char* crs_ptr,
 *                         uintptr_t crs_len, const char* algorithm_ptr,
 *                         uintptr_t algorithm_len);
 * The C trampolines below synthesize a full EngineSchemaVisitor with all 22
 * type-specific function pointers set to small dispatchers that pack arguments
 * into the flat `kind` callback. This avoids needing 22 separate FFI @Delegate
 * functional interfaces on the Java side.
 *
 * Kind code mapping (must match Java side):
 *   0=struct, 1=array, 2=map, 3=decimal, 4=string, 5=long, 6=integer, 7=short,
 *   8=byte, 9=float, 10=double, 11=boolean, 12=binary, 13=date, 14=timestamp,
 *   15=timestamp_ntz, 16=variant, 17=void, 18=interval_year_month,
 *   19=interval_day_time, 20=geometry, 21=geography, 22=user_defined.
 */

/* MUST stay in sync with delta.io.unified.internal.ffi.SchemaKinds.KIND_*
 * (the canonical Java definitions). These C macros are load-bearing for the
 * trampoline switches below; SchemaKinds is the single source of truth. */
#define NATIVE_SCHEMA_KIND_STRUCT 0
#define NATIVE_SCHEMA_KIND_ARRAY 1
#define NATIVE_SCHEMA_KIND_MAP 2
#define NATIVE_SCHEMA_KIND_DECIMAL 3
#define NATIVE_SCHEMA_KIND_STRING 4
#define NATIVE_SCHEMA_KIND_LONG 5
#define NATIVE_SCHEMA_KIND_INTEGER 6
#define NATIVE_SCHEMA_KIND_SHORT 7
#define NATIVE_SCHEMA_KIND_BYTE 8
#define NATIVE_SCHEMA_KIND_FLOAT 9
#define NATIVE_SCHEMA_KIND_DOUBLE 10
#define NATIVE_SCHEMA_KIND_BOOLEAN 11
#define NATIVE_SCHEMA_KIND_BINARY 12
#define NATIVE_SCHEMA_KIND_DATE 13
#define NATIVE_SCHEMA_KIND_TIMESTAMP 14
#define NATIVE_SCHEMA_KIND_TIMESTAMP_NTZ 15
#define NATIVE_SCHEMA_KIND_VARIANT 16
#define NATIVE_SCHEMA_KIND_VOID 17
#define NATIVE_SCHEMA_KIND_INTERVAL_YEAR_MONTH 18
#define NATIVE_SCHEMA_KIND_INTERVAL_DAY_TIME 19
#define NATIVE_SCHEMA_KIND_GEOMETRY 20
#define NATIVE_SCHEMA_KIND_GEOGRAPHY 21
#define NATIVE_SCHEMA_KIND_USER_DEFINED 22

typedef uintptr_t (*SchemaAllocFn)(uintptr_t reserve);

typedef void (*SchemaVisitFn)(int32_t kind, uintptr_t sibling_list_id, const char* name_ptr,
                              uintptr_t name_len, bool is_nullable, const CMetadataMap* meta,
                              uintptr_t child_list_id, int32_t precision, int32_t scale,
                              const char* crs_ptr, uintptr_t crs_len, const char* algorithm_ptr,
                              uintptr_t algorithm_len);

/* Bag passed via EngineSchemaVisitor.data so trampolines can find Java callbacks. */
typedef struct {
  SchemaAllocFn alloc_cb;
  SchemaVisitFn visit_cb;
} SchemaCtx;

static uintptr_t kernel_schema_alloc_tramp(void* data, uintptr_t reserve) {
  SchemaCtx* ctx = (SchemaCtx*)data;
  return ctx->alloc_cb(reserve);
}

#define NATIVE_SCHEMA_PRIMITIVE_TRAMP(name, kind)                                                \
  static void kernel_schema_visit_##name##_tramp(void* data, uintptr_t sibling,                  \
                                                 KernelStringSlice fname, bool nullable,         \
                                                 const CMetadataMap* meta) {                     \
    SchemaCtx* ctx = (SchemaCtx*)data;                                                           \
    ctx->visit_cb((kind), sibling, fname.ptr, fname.len, nullable, meta, 0, 0, 0, NULL, 0, NULL, \
                  0);                                                                            \
  }

NATIVE_SCHEMA_PRIMITIVE_TRAMP(string, NATIVE_SCHEMA_KIND_STRING)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(long, NATIVE_SCHEMA_KIND_LONG)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(integer, NATIVE_SCHEMA_KIND_INTEGER)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(short, NATIVE_SCHEMA_KIND_SHORT)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(byte, NATIVE_SCHEMA_KIND_BYTE)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(float, NATIVE_SCHEMA_KIND_FLOAT)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(double, NATIVE_SCHEMA_KIND_DOUBLE)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(boolean, NATIVE_SCHEMA_KIND_BOOLEAN)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(binary, NATIVE_SCHEMA_KIND_BINARY)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(date, NATIVE_SCHEMA_KIND_DATE)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(timestamp, NATIVE_SCHEMA_KIND_TIMESTAMP)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(timestamp_ntz, NATIVE_SCHEMA_KIND_TIMESTAMP_NTZ)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(variant, NATIVE_SCHEMA_KIND_VARIANT)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(void, NATIVE_SCHEMA_KIND_VOID)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(interval_year_month, NATIVE_SCHEMA_KIND_INTERVAL_YEAR_MONTH)
NATIVE_SCHEMA_PRIMITIVE_TRAMP(interval_day_time, NATIVE_SCHEMA_KIND_INTERVAL_DAY_TIME)

#define NATIVE_SCHEMA_COMPLEX_TRAMP(name, kind)                                                \
  static void kernel_schema_visit_##name##_tramp(void* data, uintptr_t sibling,                \
                                                 KernelStringSlice fname, bool nullable,       \
                                                 const CMetadataMap* meta, uintptr_t child) {  \
    SchemaCtx* ctx = (SchemaCtx*)data;                                                         \
    ctx->visit_cb((kind), sibling, fname.ptr, fname.len, nullable, meta, child, 0, 0, NULL, 0, \
                  NULL, 0);                                                                    \
  }

NATIVE_SCHEMA_COMPLEX_TRAMP(struct, NATIVE_SCHEMA_KIND_STRUCT)
NATIVE_SCHEMA_COMPLEX_TRAMP(array, NATIVE_SCHEMA_KIND_ARRAY)
NATIVE_SCHEMA_COMPLEX_TRAMP(map, NATIVE_SCHEMA_KIND_MAP)

static void kernel_schema_visit_decimal_tramp(void* data, uintptr_t sibling,
                                              KernelStringSlice fname, bool nullable,
                                              const CMetadataMap* meta, uint8_t precision,
                                              uint8_t scale) {
  SchemaCtx* ctx = (SchemaCtx*)data;
  ctx->visit_cb(NATIVE_SCHEMA_KIND_DECIMAL, sibling, fname.ptr, fname.len, nullable, meta, 0,
                precision, scale, NULL, 0, NULL, 0);
}

static void kernel_schema_visit_geometry_tramp(void* data, uintptr_t sibling,
                                               KernelStringSlice fname, bool nullable,
                                               const CMetadataMap* meta, KernelStringSlice crs) {
  SchemaCtx* ctx = (SchemaCtx*)data;
  ctx->visit_cb(NATIVE_SCHEMA_KIND_GEOMETRY, sibling, fname.ptr, fname.len, nullable, meta, 0, 0, 0,
                crs.ptr, crs.len, NULL, 0);
}

static void kernel_schema_visit_geography_tramp(void* data, uintptr_t sibling,
                                                KernelStringSlice fname, bool nullable,
                                                const CMetadataMap* meta, KernelStringSlice crs,
                                                KernelStringSlice algorithm) {
  SchemaCtx* ctx = (SchemaCtx*)data;
  ctx->visit_cb(NATIVE_SCHEMA_KIND_GEOGRAPHY, sibling, fname.ptr, fname.len, nullable, meta, 0, 0,
                0, crs.ptr, crs.len, algorithm.ptr, algorithm.len);
}

static void kernel_schema_visit_user_defined_tramp(void* data, uintptr_t sibling,
                                                  KernelStringSlice fname, bool nullable,
                                                  const CMetadataMap* meta, uintptr_t child,
                                                  FfiNullableStringMap annotation) {
  /* Reject this kind rather than dropping its annotation and exposing only its physical type. */
  (void)annotation;
  SchemaCtx* ctx = (SchemaCtx*)data;
  ctx->visit_cb(NATIVE_SCHEMA_KIND_USER_DEFINED, sibling, fname.ptr, fname.len, nullable, meta, child,
               0, 0, NULL, 0, NULL, 0);
}

void kernel_scan_builder_build(HandleExclusiveScanBuilder builder, void* engine,
                               ExternResultHandleSharedScan* out) {
  *out = scan_builder_build(builder, engine);
}

/* Borrow the ID and engine; consume the builder on success and error. */
void kernel_scan_builder_with_correlation_id(HandleExclusiveScanBuilder builder,
                                             HandleSharedExternEngine engine, const char* id_ptr,
                                             uintptr_t id_len,
                                             ExternResultHandleExclusiveScanBuilder* out) {
  KernelStringSlice id = {id_ptr, id_len};
  *out = scan_builder_with_correlation_id(builder, engine, id);
}

/* Build tagged FfiStatsOptions from Java's flat (tag, columns, len) arguments. Column paths
 * are read only for column-selecting tags; ExternResult returns through an output pointer.
 * Builder is consumed on success and error; engine and column paths are borrowed.
 * The Java caller must supply a valid FfiStatsOptions_Tag, as required by the Rust ABI. */
void kernel_scan_builder_with_stats(HandleExclusiveScanBuilder builder, void* engine, int32_t tag,
                                    const FfiColumnName* columns, uintptr_t columns_len,
                                    ExternResultHandleExclusiveScanBuilder* out) {
  FfiStatsOptions options = {.tag = (FfiStatsOptions_Tag)tag};
  FfiColumnNameArray paths = {.ptr = columns, .len = columns_len};
  switch (options.tag) {
    case FfiStatsOptionsStructColumns:
      options.struct_columns = paths;
      break;
    case FfiStatsOptionsAllStructWithExtraIndexed:
      options.all_struct_with_extra_indexed = paths;
      break;
    default:
      break;
  }
  *out = scan_builder_with_stats(builder, engine, &options);
}

/* This setter consumes the builder and returns a fresh handle without an ExternResult.
 * The selector is a plain int32_t because FFI has no enum-by-value marshalling.
 * The ABI checks validate its size and values against the generated header. */
HandleExclusiveScanBuilder kernel_scan_builder_with_partition_values(
    HandleExclusiveScanBuilder builder, int32_t options) {
  return scan_builder_with_partition_values(builder, (FfiPartitionValuesOptions)options);
}

void kernel_get_snapshot_builder_from(HandleSharedSnapshot prev_snapshot, void* engine,
                                      ExternResultHandleExclusiveSnapshotBuilder* out) {
  *out = get_snapshot_builder_from(prev_snapshot, engine);
}

void kernel_scan_metadata_iter_init(void* engine, HandleSharedScan scan,
                                    ExternResultHandleSharedScanMetadataIterator* out) {
  *out = scan_metadata_iter_init(engine, scan);
}

void kernel_scan_metadata_next_arrow(HandleSharedScanMetadataIterator data, void* engine,
                                     ExternResultScanMetadataArrowResult* out) {
  *out = scan_metadata_next_arrow(data, engine);
}

uintptr_t kernel_visit_schema(HandleSharedSchema schema, SchemaAllocFn alloc_cb,
                              SchemaVisitFn visit_cb) {
  SchemaCtx ctx = {alloc_cb, visit_cb};
  EngineSchemaVisitor visitor;
  visitor.data = &ctx;
  visitor.make_field_list = kernel_schema_alloc_tramp;
  visitor.visit_struct = kernel_schema_visit_struct_tramp;
  visitor.visit_array = kernel_schema_visit_array_tramp;
  visitor.visit_map = kernel_schema_visit_map_tramp;
  visitor.visit_decimal = kernel_schema_visit_decimal_tramp;
  visitor.visit_string = kernel_schema_visit_string_tramp;
  visitor.visit_long = kernel_schema_visit_long_tramp;
  visitor.visit_integer = kernel_schema_visit_integer_tramp;
  visitor.visit_short = kernel_schema_visit_short_tramp;
  visitor.visit_byte = kernel_schema_visit_byte_tramp;
  visitor.visit_float = kernel_schema_visit_float_tramp;
  visitor.visit_double = kernel_schema_visit_double_tramp;
  visitor.visit_boolean = kernel_schema_visit_boolean_tramp;
  visitor.visit_binary = kernel_schema_visit_binary_tramp;
  visitor.visit_date = kernel_schema_visit_date_tramp;
  visitor.visit_timestamp = kernel_schema_visit_timestamp_tramp;
  visitor.visit_timestamp_ntz = kernel_schema_visit_timestamp_ntz_tramp;
  visitor.visit_interval_year_month = kernel_schema_visit_interval_year_month_tramp;
  visitor.visit_interval_day_time = kernel_schema_visit_interval_day_time_tramp;
  visitor.visit_void = kernel_schema_visit_void_tramp;
  visitor.visit_variant = kernel_schema_visit_variant_tramp;
  visitor.visit_geometry = kernel_schema_visit_geometry_tramp;
  visitor.visit_geography = kernel_schema_visit_geography_tramp;
  visitor.visit_user_defined = kernel_schema_visit_user_defined_tramp;
  return visit_schema(schema, &visitor);
}

/* === Write-path FFI-friendly out-parameter wrappers ======================= */

/* Borrows snapshot, info_ptr, and engine. Returns an owned builder on success. */
void kernel_new_update_table_txn_builder(
    void* snapshot, int32_t operation, const char* info_ptr, uintptr_t info_len, bool data_change,
    void* engine, ExternResultHandleExclusiveUpdateTableTransactionBuilder* out) {
  KernelStringSlice info = {info_ptr, info_len};
  *out = new_update_table_txn_builder(snapshot, (KernelUpdateTableOperation)operation, info,
                                      data_change, engine);
}

/* Borrows snapshot, both strings, and engine. Returns an owned builder on success. */
void kernel_new_update_table_txn_builder_with_custom_operation(
    void* snapshot, const char* op_ptr, uintptr_t op_len, const char* info_ptr, uintptr_t info_len,
    bool data_change, void* engine, ExternResultHandleExclusiveUpdateTableTransactionBuilder* out) {
  KernelStringSlice operation = {op_ptr, op_len};
  KernelStringSlice info = {info_ptr, info_len};
  *out = new_update_table_txn_builder_with_custom_operation(snapshot, operation, info, data_change,
                                                            engine);
}

/* Consumes builder on success and error; borrows app_id_ptr, engine, and out. */
void kernel_update_table_txn_builder_with_transaction_id(
    HandleExclusiveUpdateTableTransactionBuilder builder, const char* app_id_ptr,
    uintptr_t app_id_len, int64_t version, void* engine,
    ExternResultHandleExclusiveUpdateTableTransactionBuilder* out) {
  KernelStringSlice app_id = {app_id_ptr, app_id_len};
  *out = update_table_txn_builder_with_transaction_id(builder, app_id, version, engine);
}

/* Consumes builder on success and error; borrows engine and out. */
void kernel_update_table_txn_builder_build(HandleExclusiveUpdateTableTransactionBuilder builder,
                                           void* engine,
                                           ExternResultHandleExclusiveUpdateTableTransaction* out) {
  *out = update_table_txn_builder_build(builder, engine);
}

/* Consumes txn on success and error; borrows domain_ptr, config_ptr, engine, and out. */
void kernel_update_table_txn_with_domain_metadata(
    HandleExclusiveUpdateTableTransaction txn, const char* domain_ptr, uintptr_t domain_len,
    const char* config_ptr, uintptr_t config_len, void* engine,
    ExternResultHandleExclusiveUpdateTableTransaction* out) {
  KernelStringSlice domain = {domain_ptr, domain_len};
  KernelStringSlice configuration = {config_ptr, config_len};
  *out = update_table_txn_with_domain_metadata(txn, domain, configuration, engine);
}

/* Consumes txn on success and error; borrows domain_ptr, engine, and out. */
void kernel_update_table_txn_with_domain_metadata_removed(
    HandleExclusiveUpdateTableTransaction txn, const char* domain_ptr, uintptr_t domain_len,
    void* engine, ExternResultHandleExclusiveUpdateTableTransaction* out) {
  KernelStringSlice domain = {domain_ptr, domain_len};
  *out = update_table_txn_with_domain_metadata_removed(txn, domain, engine);
}

/* Consumes txn on success and error; borrows metrics, engine, and out. */
void kernel_update_table_txn_with_operation_metrics(
    HandleExclusiveUpdateTableTransaction txn, const FfiNullableStringMap* metrics, void* engine,
    ExternResultHandleExclusiveUpdateTableTransaction* out) {
  *out = update_table_txn_with_operation_metrics(txn, metrics, engine);
}

/* Consumes txn on success and error; borrows metrics, engine, and out. */
void kernel_create_table_txn_with_operation_metrics(
    HandleExclusiveCreateTableTransaction txn, const FfiNullableStringMap* metrics, void* engine,
    ExternResultHandleExclusiveCreateTableTransaction* out) {
  *out = create_table_txn_with_operation_metrics(txn, metrics, engine);
}

/* Consumes txn on success and error; borrows engine and out. */
void kernel_update_table_txn_with_row_tracking_high_water_mark(
    HandleExclusiveUpdateTableTransaction txn, int64_t high_water_mark, void* engine,
    ExternResultHandleExclusiveUpdateTableTransaction* out) {
  *out = update_table_txn_with_row_tracking_high_water_mark(txn, high_water_mark, engine);
}

/* Consumes txn on success and error; borrows engine and out. */
void kernel_update_table_txn_commit(HandleExclusiveUpdateTableTransaction txn, void* engine,
                                    ExternResultHandleExclusiveCommittedTransaction* out) {
  *out = update_table_txn_commit(txn, engine);
}

/* Consumes txn on success and error; borrows path_ptr, engine, and out. */
void kernel_update_table_txn_with_root_manifest_file(
    HandleExclusiveUpdateTableTransaction txn, const char* path_ptr, uintptr_t path_len,
    int64_t last_modified, uintptr_t size, void* engine,
    ExternResultHandleExclusiveUpdateTableTransaction* out) {
  FileMeta file = {.path = {path_ptr, path_len}, .last_modified = last_modified, .size = size};
  *out = update_table_txn_with_root_manifest_file(txn, &file, engine);
}

/* Borrows txn and out. The returned snapshot handle is independently owned. */
void kernel_committed_transaction_post_commit_snapshot(HandleExclusiveCommittedTransaction txn,
                                                       OptionalValueHandleSharedSnapshot* out) {
  *out = committed_transaction_post_commit_snapshot(&txn);
}

uint64_t kernel_committed_transaction_version(HandleExclusiveCommittedTransaction txn) {
  return committed_transaction_version(&txn);
}

/* get_engine_data takes FFI_ArrowArray BY VALUE. FFI cannot pass an
 * 80-byte struct by value, so the engine hands us a pointer to its
 * Arrow-allocated FFI_ArrowArray. The shim moves it into the by-value
 * parameter as the C Data Interface defines a move: copy the struct, then
 * mark the source released. The kernel consumes the array on success and on
 * error, and only borrows the schema, which the caller must still release. */
void kernel_get_engine_data(FFI_ArrowArray* array_ptr, const struct FFI_ArrowSchema* schema_ptr,
                            const ErrorAllocators* allocate_error,
                            ExternResultHandleExclusiveEngineData* out) {
  FFI_ArrowArray array = *array_ptr;
  array_ptr->release = NULL;
  *out = get_engine_data(array, schema_ptr, allocate_error);
}

/* Consumes data on success and error; mutably borrows txn.
 * Borrows selection_vector, engine, and out. */
void kernel_update_table_txn_remove_files(HandleExclusiveUpdateTableTransaction txn,
                                          HandleExclusiveEngineData data,
                                          const uint8_t* selection_vector,
                                          uintptr_t selection_vector_len, void* engine,
                                          ExternResultbool* out) {
  *out = update_table_txn_remove_files(txn, data, selection_vector, selection_vector_len, engine);
}

/* === Deletion-vector update shims ========================================= */

void kernel_dv_descriptor_new(int32_t storage_type, const char* path_ptr, uintptr_t path_len,
                              bool has_offset, int32_t offset, int32_t size_in_bytes,
                              int64_t cardinality, void* engine,
                              ExternResultHandleExclusiveDvDescriptor* out) {
  KernelStringSlice path = {path_ptr, path_len};
  *out =
      dv_descriptor_new(storage_type, path, has_offset, offset, size_in_bytes, cardinality, engine);
}

void kernel_dv_descriptor_map_insert(HandleExclusiveDvDescriptorMap map, const char* path_ptr,
                                     uintptr_t path_len, HandleExclusiveDvDescriptor descriptor,
                                     void* engine, ExternResultbool* out) {
  KernelStringSlice path = {path_ptr, path_len};
  *out = dv_descriptor_map_insert(map, path, descriptor, engine);
}

/* Consumes dv_map and scan_iter on success and error; mutably borrows txn.
 * Borrows engine and out. */
void kernel_update_table_txn_update_deletion_vectors(HandleExclusiveUpdateTableTransaction txn,
                                                     HandleExclusiveDvDescriptorMap dv_map,
                                                     HandleSharedScanMetadataIterator scan_iter,
                                                     void* engine, ExternResultbool* out) {
  *out = update_table_txn_update_deletion_vectors(txn, dv_map, scan_iter, engine);
}

/* === scan_builder_with_{predicate,schema} FFI-friendly wrappers ============
 *
 * The kernel takes a struct-by-pointer (EngineSchema / EnginePredicate) where
 * one field is a function pointer. Rather than expose those structs as FFI
 * @Struct types (which would require Java to materialize a function-pointer
 * field), the shim builds the struct on the stack from a flat (visitor_fn,
 * engine_data) callback pair. The Java side passes a FFI @Delegate that
 * captures whatever state it needs in its closure -- the engine_data void*
 * argument is unused on the Java side because closures already carry state. */

typedef uintptr_t (*SchemaPushVisitorFn)(void* engine_data, struct KernelSchemaVisitorState* state);
typedef uintptr_t (*PredicatePushVisitorFn)(void* engine_data,
                                            struct KernelExpressionVisitorState* state);

void kernel_scan_builder_with_predicate(HandleExclusiveScanBuilder builder, void* engine,
                                        PredicatePushVisitorFn visitor, void* engine_data,
                                        ExternResultHandleExclusiveScanBuilder* out) {
  EnginePredicate predicate;
  predicate.predicate = engine_data;
  predicate.visitor = visitor;
  *out = scan_builder_with_predicate(builder, engine, &predicate);
}

void kernel_scan_builder_with_schema(HandleExclusiveScanBuilder builder, void* engine,
                                     SchemaPushVisitorFn visitor, void* engine_data,
                                     ExternResultHandleExclusiveScanBuilder* out) {
  EngineSchema schema;
  schema.schema = engine_data;
  schema.visitor = visitor;
  *out = scan_builder_with_schema(builder, engine, &schema);
}

/* CREATE TABLE shim wrappers. Same EngineSchema-by-pointer pattern as
 * kernel_scan_builder_with_schema; the kernel calls into Java through the
 * visitor fn pointer to enumerate schema fields. */
void kernel_new_create_table_txn_builder(
    const char* path_ptr, uintptr_t path_len, SchemaPushVisitorFn visitor, void* schema_data,
    const char* engine_info_ptr, uintptr_t engine_info_len, bool data_change, void* engine,
    ExternResultHandleExclusiveCreateTableTransactionBuilder* out) {
  KernelStringSlice path = {path_ptr, path_len};
  KernelStringSlice info = {engine_info_ptr, engine_info_len};
  EngineSchema schema;
  schema.schema = schema_data;
  schema.visitor = visitor;
  *out = new_create_table_txn_builder(path, &schema, info, data_change, engine);
}

/* Consumes builder on success and error; borrows key_ptr, value_ptr, engine, and out. */
void kernel_create_table_txn_builder_with_table_property(
    void* builder, const char* key_ptr, uintptr_t key_len, const char* value_ptr,
    uintptr_t value_len, void* engine,
    ExternResultHandleExclusiveCreateTableTransactionBuilder* out) {
  KernelStringSlice key = {key_ptr, key_len};
  KernelStringSlice value = {value_ptr, value_len};
  *out = create_table_txn_builder_with_table_property(builder, key, value, engine);
}

/* Consumes builder on success and error; borrows columns, engine, and out. */
void kernel_create_table_txn_builder_with_partition_columns(
    void* builder, const KernelStringSlice* columns, uintptr_t num_columns, void* engine,
    ExternResultHandleExclusiveCreateTableTransactionBuilder* out) {
  *out = create_table_txn_builder_with_partition_columns(builder, columns, num_columns, engine);
}

/* Consumes builder on success and error; borrows columns, engine, and out. */
void kernel_create_table_txn_builder_with_clustering_columns(
    void* builder, const FfiColumnName* columns, uintptr_t num_columns, void* engine,
    ExternResultHandleExclusiveCreateTableTransactionBuilder* out) {
  FfiColumnNameArray paths = {columns, num_columns};
  *out = create_table_txn_builder_with_clustering_columns(builder, paths, engine);
}

/* Consumes builder on success and error; borrows engine and out. */
void kernel_create_table_txn_builder_build(void* builder, void* engine,
                                           ExternResultHandleExclusiveCreateTableTransaction* out) {
  *out = create_table_txn_builder_build(builder, engine);
}

/* Consumes builder and committer on success and error; borrows engine and out. */
void kernel_create_table_txn_builder_build_with_committer(
    void* builder, void* engine, void* committer,
    ExternResultHandleExclusiveCreateTableTransaction* out) {
  *out = create_table_txn_builder_build_with_committer(builder, engine, committer);
}

/* Consumes txn on success and error; borrows domain_ptr, config_ptr, engine, and out. */
void kernel_create_table_txn_with_domain_metadata(
    void* txn, const char* domain_ptr, uintptr_t domain_len, const char* config_ptr,
    uintptr_t config_len, void* engine, ExternResultHandleExclusiveCreateTableTransaction* out) {
  KernelStringSlice domain = {domain_ptr, domain_len};
  KernelStringSlice configuration = {config_ptr, config_len};
  *out = create_table_txn_with_domain_metadata(txn, domain, configuration, engine);
}

/* Consumes txn on success and error; borrows engine and out. */
void kernel_create_table_txn_commit(void* txn, void* engine,
                                    ExternResultHandleExclusiveCommittedTransaction* out) {
  *out = create_table_txn_commit(txn, engine);
}

/* === visit_field_* trampoline shims (engine -> kernel downcalls) ==========
 *
 * The kernel functions return ExternResultusize by value, which FFI cannot
 * consume when the struct is larger than 8 bytes. Primitive functions share
 * one kind-dispatch trampoline; functions with extra arguments use dedicated
 * out-parameter shims. */

void kernel_visit_metadata_value(CMetadataMap* state, const char* key_ptr, uintptr_t key_len,
                                 int32_t kind, const char* value_ptr, uintptr_t value_len,
                                 const ErrorAllocators* alloc_err, ExternResultbool* out) {
  if (kind < MetadataNumber || kind > MetadataJson) {
    static const char MESSAGE[] = "Invalid metadata value kind";
    KernelStringSlice error_message = {MESSAGE, sizeof(MESSAGE) - 1};
    out->tag = Errbool;
    KernelErrorInfo info = {.code = SchemaError, .message = error_message};
    out->err = alloc_err->allocate_kernel_error(alloc_err->context, &info);
    return;
  }
  KernelStringSlice key = {key_ptr, key_len};
  KernelStringSlice value = {value_ptr, value_len};
  *out = visit_metadata_value(state, key, (CMetadataValueKind)kind, value, alloc_err);
}

void kernel_visit_field_primitive(struct KernelSchemaVisitorState* state, int32_t kind,
                                  const char* name_ptr, uintptr_t name_len, bool nullable,
                                  MetadataPushVisitorFn metadata_visitor, void* metadata_context,
                                  const ErrorAllocators* alloc_err, ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  /* SchemaKinds.KIND_* values must match NATIVE_SCHEMA_KIND_*. */
  switch (kind) {
    case NATIVE_SCHEMA_KIND_STRING:
      *out = visit_field_string(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_LONG:
      *out = visit_field_long(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_INTEGER:
      *out = visit_field_integer(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_SHORT:
      *out = visit_field_short(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_BYTE:
      *out = visit_field_byte(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_FLOAT:
      *out = visit_field_float(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_DOUBLE:
      *out = visit_field_double(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_BOOLEAN:
      *out = visit_field_boolean(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_BINARY:
      *out = visit_field_binary(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_DATE:
      *out = visit_field_date(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_TIMESTAMP:
      *out = visit_field_timestamp(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_TIMESTAMP_NTZ:
      *out = visit_field_timestamp_ntz(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_INTERVAL_YEAR_MONTH:
      *out = visit_field_interval_year_month(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_INTERVAL_DAY_TIME:
      *out = visit_field_interval_day_time(state, name, nullable, metadata_ptr, alloc_err);
      break;
    case NATIVE_SCHEMA_KIND_VOID:
      *out = visit_field_void(state, name, nullable, metadata_ptr, alloc_err);
      break;
    default:
      /* Unknown kind: invoke allocate_kernel_error so ErrorCallback captures
       * a recognizable message and error type. A failed callback may return
       * NULL; Java reports its recorded fallback state. */
      {
        static const char MSG[] = "kernel_visit_field_primitive: unknown kind";
        KernelStringSlice slice = {MSG, sizeof(MSG) - 1};
        /* No dedicated kernel variant exists for shim-side misuse. */
        KernelErrorInfo info = {.code = UnknownError, .message = slice};
        void* err = alloc_err->allocate_kernel_error(alloc_err->context, &info);
        out->tag = Errusize;
        out->err = err;
      }
      break;
  }
}

void kernel_visit_field_decimal(struct KernelSchemaVisitorState* state, const char* name_ptr,
                                uintptr_t name_len, uint8_t precision, uint8_t scale, bool nullable,
                                MetadataPushVisitorFn metadata_visitor, void* metadata_context,
                                const ErrorAllocators* alloc_err, ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  *out = visit_field_decimal(state, name, precision, scale, nullable, metadata_ptr, alloc_err);
}

void kernel_visit_field_geometry(struct KernelSchemaVisitorState* state, const char* name_ptr,
                                 uintptr_t name_len, const char* crs_ptr, uintptr_t crs_len,
                                 bool nullable, MetadataPushVisitorFn metadata_visitor,
                                 void* metadata_context, const ErrorAllocators* alloc_err,
                                 ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  KernelStringSlice crs = {crs_ptr, crs_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  *out = visit_field_geometry(state, name, crs, nullable, metadata_ptr, alloc_err);
}

void kernel_visit_field_geography(struct KernelSchemaVisitorState* state, const char* name_ptr,
                                  uintptr_t name_len, const char* crs_ptr, uintptr_t crs_len,
                                  const char* algorithm_ptr, uintptr_t algorithm_len, bool nullable,
                                  MetadataPushVisitorFn metadata_visitor, void* metadata_context,
                                  const ErrorAllocators* alloc_err, ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  KernelStringSlice crs = {crs_ptr, crs_len};
  KernelStringSlice algorithm = {algorithm_ptr, algorithm_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  *out = visit_field_geography(state, name, crs, algorithm, nullable, metadata_ptr, alloc_err);
}

void kernel_visit_field_struct(struct KernelSchemaVisitorState* state, const char* name_ptr,
                               uintptr_t name_len, const uintptr_t* field_ids,
                               uintptr_t field_count, bool nullable,
                               MetadataPushVisitorFn metadata_visitor, void* metadata_context,
                               const ErrorAllocators* alloc_err, ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  *out = visit_field_struct(state, name, field_ids, field_count, nullable, metadata_ptr, alloc_err);
}

void kernel_visit_field_array(struct KernelSchemaVisitorState* state, const char* name_ptr,
                              uintptr_t name_len, uintptr_t element_type_id, bool nullable,
                              MetadataPushVisitorFn metadata_visitor, void* metadata_context,
                              const ErrorAllocators* alloc_err, ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  *out = visit_field_array(state, name, element_type_id, nullable, metadata_ptr, alloc_err);
}

void kernel_visit_field_map(struct KernelSchemaVisitorState* state, const char* name_ptr,
                            uintptr_t name_len, uintptr_t key_type_id, uintptr_t value_type_id,
                            bool nullable, MetadataPushVisitorFn metadata_visitor,
                            void* metadata_context, const ErrorAllocators* alloc_err,
                            ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  *out =
      visit_field_map(state, name, key_type_id, value_type_id, nullable, metadata_ptr, alloc_err);
}

void kernel_visit_field_variant(struct KernelSchemaVisitorState* state, const char* name_ptr,
                                uintptr_t name_len, uintptr_t variant_struct_id, bool nullable,
                                MetadataPushVisitorFn metadata_visitor, void* metadata_context,
                                const ErrorAllocators* alloc_err, ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  EngineMetadata metadata = {metadata_context, metadata_visitor};
  const EngineMetadata* metadata_ptr = metadata_visitor == NULL ? NULL : &metadata;
  *out = visit_field_variant(state, name, variant_struct_id, nullable, metadata_ptr, alloc_err);
}

/* === Expression literal_* shims for the 4 with ExternResult returns ======= */

void kernel_visit_expression_column(struct KernelExpressionVisitorState* state,
                                    const KernelStringSlice* parts, uintptr_t parts_len,
                                    const ErrorAllocators* alloc_err, ExternResultusize* out) {
  /* Java builds the native KernelStringSlice[] array; forward it directly. */
  *out = visit_expression_column(state, parts, parts_len, alloc_err);
}

void kernel_visit_expression_literal_string(struct KernelExpressionVisitorState* state,
                                            const char* value_ptr, uintptr_t value_len,
                                            const ErrorAllocators* alloc_err,
                                            ExternResultusize* out) {
  KernelStringSlice value = {value_ptr, value_len};
  *out = visit_expression_literal_string(state, value, alloc_err);
}

void kernel_visit_expression_literal_decimal(struct KernelExpressionVisitorState* state,
                                             uint64_t value_hi, uint64_t value_lo,
                                             uint8_t precision, uint8_t scale,
                                             const ErrorAllocators* alloc_err,
                                             ExternResultusize* out) {
  *out = visit_expression_literal_decimal(state, value_hi, value_lo, precision, scale, alloc_err);
}

void kernel_visit_expression_literal_null(struct KernelExpressionVisitorState* state,
                                          uint8_t type_tag, uint8_t precision, uint8_t scale,
                                          const ErrorAllocators* alloc_err,
                                          ExternResultusize* out) {
  FfiTypeDescriptor type = {.tag = type_tag <= FfiTypeDescriptorNonPrimitive
                                     ? (FfiTypeDescriptor_Tag)type_tag
                                     : FfiTypeDescriptorNonPrimitive};
  if (type.tag == FfiTypeDescriptorDecimal) {
    type.decimal = (FfiTypeDescriptorDecimal_Body){.precision = precision, .scale = scale};
  }
  *out = visit_expression_literal_null(state, type, alloc_err);
}

/* === visit_predicate_{and,or} via synthesized EngineIterator ============== */

/* The kernel's visit_predicate_and / visit_predicate_or both take an
 * EngineIterator { void *data; const void* (*get_next)(void *data); }.
 * Engine constructs the iterator over its child id list and the kernel calls
 * get_next() repeatedly until it returns NULL. Each non-null return is cast
 * to usize (the child id) -- the kernel does NOT dereference the pointer.
 *
 * This shim takes a flat (ids, count) pair from FFI and synthesizes an
 * EngineIterator on the stack that yields each id as a (void*) cast. */
typedef struct {
  const uintptr_t* ids;
  uintptr_t count;
  uintptr_t pos;
} IdArrayCtx;

static const void* kernel_id_array_next(void* data) {
  IdArrayCtx* ctx = (IdArrayCtx*)data;
  if (ctx->pos >= ctx->count) {
    return NULL;
  }
  /* Yield the id as an opaque pointer; the kernel iterator re-casts to usize
   * and never dereferences. The int-to-ptr cast is required by the ABI. */
  return (const void*)ctx->ids[ctx->pos++];  // NOLINT(performance-no-int-to-ptr)
}

uintptr_t kernel_visit_predicate_and(struct KernelExpressionVisitorState* state,
                                     const uintptr_t* ids, uintptr_t count) {
  IdArrayCtx ctx = {ids, count, 0};
  EngineIterator iter = {&ctx, kernel_id_array_next};
  return visit_predicate_and(state, &iter);
}

uintptr_t kernel_visit_predicate_or(struct KernelExpressionVisitorState* state,
                                    const uintptr_t* ids, uintptr_t count) {
  IdArrayCtx ctx = {ids, count, 0};
  EngineIterator iter = {&ctx, kernel_id_array_next};
  return visit_predicate_or(state, &iter);
}

/* === Declarative plan execution (PlanExecutor) ============================ */

void kernel_allocate_kernel_string(const char* slice_ptr, uintptr_t slice_len,
                                   const ErrorAllocators* error_fn,
                                   ExternResultHandleExclusiveRustString* out) {
  KernelStringSlice slice = {slice_ptr, slice_len};
  *out = allocate_kernel_string(slice, error_fn);
}

/* FFI wrapper for `allocate_kernel_bytes` that takes a flattened (ptr, len) pair as input. */
void* kernel_allocate_kernel_bytes(const uint8_t* slice_ptr, uintptr_t slice_len) {
  KernelBytesSlice slice = {slice_ptr, slice_len};
  return allocate_kernel_bytes(slice);
}

/* Function pointer types for next/free iterator functions.
 *
 * `next` writes an `OptionalValue<EngineExecResult<T>>` into its out pointer;
 * `free` releases the engine iterator state (called exactly once by kernel). */
typedef void (*CIterNextFnC)(void* state, void* out);
typedef void (*CIterFreeFnC)(void* state);

/* ----- EngineExecResult<CPlanResult> constructors -----
 *
 * Naming convention: kernel_<C type name>_set_<variant>. The <C type name> segment
 * provides a unqiue namespace for each helper so the same set_failure /
 * set_success_* helpers can coexist for different EngineExecResult<T> and
 * OptionalValue<T> shapes without colliding. */

/* Success(CPlanResult::Unit) -- the plan produced no value (e.g. a write/commit). */
void kernel_EngineExecResultCPlanResult_set_success_unit(EngineExecResultCPlanResult* out) {
  out->tag = SuccessCPlanResult;
  out->success.tag = CPlanResultUnit;
}

/* Success(CPlanResult::Data(CEngineDataIterator{state, next, free})). */
void kernel_EngineExecResultCPlanResult_set_success_data(EngineExecResultCPlanResult* out,
                                                         void* state, CIterNextFnC next,
                                                         CIterFreeFnC free) {
  out->tag = SuccessCPlanResult;
  out->success.tag = CPlanResultData;
  out->success.data.state = state;
  out->success.data.next = (CIterNextFnHandleExclusiveEngineData)next;
  out->success.data.free = free;
}

/* Success(CPlanResult::FileMeta(CFileMetaIterator{state, next, free})). */
void kernel_EngineExecResultCPlanResult_set_success_file_meta(EngineExecResultCPlanResult* out,
                                                              void* state, CIterNextFnC next,
                                                              CIterFreeFnC free) {
  out->tag = SuccessCPlanResult;
  out->success.tag = CPlanResultFileMeta;
  out->success.file_meta.state = state;
  out->success.file_meta.next = (CIterNextFnFFI_ArrowArray)next;
  out->success.file_meta.free = free;
}

/* Success(CPlanResult::Bytes(CBytesIterator{state, next, free})). */
void kernel_EngineExecResultCPlanResult_set_success_bytes(EngineExecResultCPlanResult* out,
                                                          void* state, CIterNextFnC next,
                                                          CIterFreeFnC free) {
  out->tag = SuccessCPlanResult;
  out->success.tag = CPlanResultBytes;
  out->success.bytes.state = state;
  out->success.bytes.next = (CIterNextFnFFI_ArrowArray)next;
  out->success.bytes.free = free;
}

/* Success(CPlanResult::ParquetFooter(CParquetFooter{schema_proto})). schema_proto is
 * a Handle<ExclusiveRustBytes> carrying the proto-serialized schema. */
void kernel_EngineExecResultCPlanResult_set_success_parquet_footer(EngineExecResultCPlanResult* out,
                                                                   void* schema_proto) {
  out->tag = SuccessCPlanResult;
  out->success.tag = CPlanResultParquetFooter;
  out->success.parquet_footer.schema_proto = schema_proto;
}

/* Failure(EngineExecError{etype, message}). */
void kernel_EngineExecResultCPlanResult_set_failure(EngineExecResultCPlanResult* out, int32_t etype,
                                                    void* msg_handle) {
  out->tag = FailureCPlanResult;
  out->failure.etype = etype;
  out->failure.message = msg_handle;
}

/* ----- OptionalValue<EngineExecResult<Handle>> constructors ----- */

/* None -- iteration complete. */
void kernel_OptionalValueEngineExecResultHandle_set_none(
    OptionalValueEngineExecResultHandleExclusiveEngineData* out) {
  out->tag = NoneEngineExecResultHandleExclusiveEngineData;
}

/* Some(Success(handle)) -- yield one EngineData handle. */
void kernel_OptionalValueEngineExecResultHandle_set_some_engine_data(
    OptionalValueEngineExecResultHandleExclusiveEngineData* out, void* handle) {
  out->tag = SomeEngineExecResultHandleExclusiveEngineData;
  out->some.tag = SuccessHandleExclusiveEngineData;
  out->some.success = handle;
}

/* Some(Failure(EngineExecError{etype, message})) -- engine-side iteration error. */
void kernel_OptionalValueEngineExecResultHandle_set_failure(
    OptionalValueEngineExecResultHandleExclusiveEngineData* out, int32_t etype, void* msg_handle) {
  out->tag = SomeEngineExecResultHandleExclusiveEngineData;
  out->some.tag = FailureHandleExclusiveEngineData;
  out->some.failure.etype = etype;
  out->some.failure.message = msg_handle;
}

/* ----- OptionalValue<EngineExecResult<FFI_ArrowArray>> constructors ----- */

/* None -- iteration complete. */
void kernel_OptionalValueEngineExecResultArrowArray_set_none(
    OptionalValueEngineExecResultFFI_ArrowArray* out) {
  out->tag = NoneEngineExecResultFFI_ArrowArray;
}

/* Some(Success(array)) -- yield one item as an FFI_ArrowArray. */
void kernel_OptionalValueEngineExecResultArrowArray_set_some_array(
    OptionalValueEngineExecResultFFI_ArrowArray* out, const FFI_ArrowArray* array_ptr) {
  out->tag = SomeEngineExecResultFFI_ArrowArray;
  out->some.tag = SuccessFFI_ArrowArray;
  out->some.success = *array_ptr;
}

/* Some(Failure(EngineExecError{etype, message})) */
void kernel_OptionalValueEngineExecResultArrowArray_set_failure(
    OptionalValueEngineExecResultFFI_ArrowArray* out, int32_t etype, void* msg_handle) {
  out->tag = SomeEngineExecResultFFI_ArrowArray;
  out->some.tag = FailureFFI_ArrowArray;
  out->some.failure.etype = etype;
  out->some.failure.message = msg_handle;
}

/* === Opaque-predicate FFI surface (delta-kernel-rs#2627) ===================
 *
 * visit_predicate_opaque{,_with_eval} return ExternResult<usize> by value; we wrap
 * them as out-param helpers, with children passing through the same flat-id-array
 * adapter as visit_predicate_and / _or.
 *
 * visit_predicate_opaque_with_eval takes a COpaqueEvalCallbacks struct BY VALUE
 * (engine_state + two eval callbacks + a destructor) at visit time -- there is no
 * separate context handle. FFI can't pass a multi-field struct by value, so this
 * shim builds it. Kernel takes ownership of engine_state and calls free_state
 * exactly once when the predicate (and any data-skipping clones) drop.
 *
 * The two eval callbacks take args_in BY VALUE (the engine owns it and releases its
 * Arrow handles) and use the OUT-POINTER convention for the result: each receives a
 * pointer to a kernel-owned EngineExecResult<ArrowFFIData> pre-initialized to Uninit,
 * and writes Success(ArrowFFIData) into it on success (leaving Uninit on failure,
 * which kernel treats as an error). The Java delegate performs the write directly (it
 * knows the layout), so the C trampolines forward `out` and a pointer to the by-value
 * args_in. */

void kernel_visit_predicate_opaque(struct KernelExpressionVisitorState* state, const char* name_ptr,
                                   uintptr_t name_len, const uintptr_t* ids, uintptr_t count,
                                   const ErrorAllocators* allocate_error, ExternResultusize* out) {
  KernelStringSlice name = {name_ptr, name_len};
  IdArrayCtx ctx = {ids, count, 0};
  EngineIterator iter = {&ctx, kernel_id_array_next};
  *out = visit_predicate_opaque(state, name, &iter, allocate_error);
}

/* The Java delegates. op_name is split into (ptr, len) matching the @Delegate's
 * parameter list, and the by-value args_in is forwarded as a pointer to the
 * trampoline's local copy. The eval delegates write the EngineExecResult into
 * `out` (Success / leave Uninit on failure) and return void. */
typedef void (*JavaEvalPredFn)(void* engine_state, const char* op_name_ptr, uintptr_t op_name_len,
                               ArrowFFIData* args_in, bool inverted, void* out);
typedef void (*JavaFreeStateFn)(void* engine_state);

typedef struct {
  JavaEvalPredFn java_eval_pred_rows;
  JavaEvalPredFn java_eval_pred_stats;
  JavaFreeStateFn java_free_state;
} EvalCtx;

static void kernel_eval_pred_rows_trampoline(void* engine_state, KernelStringSlice op_name,
                                             ArrowFFIData args_in, bool inverted,
                                             EngineExecResultArrowFFIData* out) {
  EvalCtx* ctx = (EvalCtx*)engine_state;
  ctx->java_eval_pred_rows(engine_state, op_name.ptr, op_name.len, &args_in, inverted, out);
}

static void kernel_eval_pred_stats_trampoline(void* engine_state, KernelStringSlice op_name,
                                              ArrowFFIData args_in, bool inverted,
                                              EngineExecResultArrowFFIData* out) {
  EvalCtx* ctx = (EvalCtx*)engine_state;
  ctx->java_eval_pred_stats(engine_state, op_name.ptr, op_name.len, &args_in, inverted, out);
}

/* Kernel-facing free_state: invoke the Java destructor (if any), then free the ctx. */
static void kernel_free_state_trampoline(void* engine_state) {
  EvalCtx* ctx = (EvalCtx*)engine_state;
  if (ctx->java_free_state) {
    ctx->java_free_state(engine_state);
  }
  free(ctx);
}

/* Build the callbacks struct -- with a fresh per-call EvalCtx holding the Java
 * delegate pointers -- and pass it by value to the kernel, which takes ownership of
 * engine_state (freed via free_state when the predicate drops). The Java callback
 * objects must outlive every predicate built here; the caller's OpaqueEvalContext
 * keeps them reachable. */
void kernel_visit_predicate_opaque_with_eval(
    struct KernelExpressionVisitorState* state, const char* name_ptr, uintptr_t name_len,
    const uintptr_t* ids, uintptr_t count, JavaEvalPredFn eval_pred_rows,
    JavaEvalPredFn eval_pred_stats, JavaFreeStateFn free_state,
    const ErrorAllocators* allocate_error, ExternResultusize* out) {
  EvalCtx* ctx = (EvalCtx*)malloc(sizeof(EvalCtx));
  if (!ctx) {
    abort(); /* 24-byte alloc; failure means the process is already out of memory. */
  }
  ctx->java_eval_pred_rows = eval_pred_rows;
  ctx->java_eval_pred_stats = eval_pred_stats;
  ctx->java_free_state = free_state;
  KernelStringSlice name = {name_ptr, name_len};
  IdArrayCtx idctx = {ids, count, 0};
  EngineIterator iter = {&idctx, kernel_id_array_next};
  COpaqueEvalCallbacks callbacks = {ctx, kernel_eval_pred_rows_trampoline,
                                    kernel_eval_pred_stats_trampoline,
                                    kernel_free_state_trampoline};
  *out = visit_predicate_opaque_with_eval(state, name, &iter, callbacks, allocate_error);
}

/* === CommitRange =========================================================== */

/* Visitor function-pointer types. The kernel hands the engine an owned handle
 * per yielded item; the Java @Delegate stashes it and processes it after the
 * downcall returns (so no Arrow work runs inside the upcall). */
typedef void (*CommitActionVisitorFn)(void* engine_context, HandleSharedCommitAction commit_action);
typedef void (*CommitFileVisitorFn)(void* engine_context, const FfiCommitFile* commit_file);
typedef void (*EngineDataVisitorFn)(void* engine_context, HandleExclusiveEngineData engine_data);

void kernel_commit_range_builder_for(const char* path_ptr, uintptr_t path_len,
                                     uint64_t start_version, void* engine,
                                     ExternResultHandleExclusiveCommitRangeBuilder* out) {
  KernelStringSlice path = {path_ptr, path_len};
  *out = commit_range_builder_for(path, start_version, engine);
}

void kernel_commit_range_builder_set_log_tail(HandleExclusiveCommitRangeBuilder builder,
                                              const FfiLogPath* paths_ptr, uintptr_t paths_len,
                                              uint64_t max_catalog_version,
                                              ExternResultHandleExclusiveCommitRangeBuilder* out) {
  LogPathArray log_tail = {paths_ptr, paths_len};
  *out = commit_range_builder_with_log_tail(builder, log_tail, max_catalog_version);
}

void kernel_commit_range_builder_build(void* builder, ExternResultHandleSharedCommitRange* out) {
  *out = commit_range_builder_build(builder);
}

void kernel_commit_action_get_actions(void* commit_action, void* engine,
                                      ExternResultHandleExclusiveFileReadResultIterator* out) {
  *out = commit_action_get_actions(commit_action, engine);
}

void kernel_commit_range_commits(void* commit_range, void* engine, const DeltaAction* actions,
                                 uintptr_t actions_len,
                                 ExternResultHandleSharedCommitActionsIterator* out) {
  *out = commit_range_commits(commit_range, engine, actions, actions_len);
}

void kernel_commit_range_commits_with_snapshot(void* commit_range, void* engine,
                                               void* start_snapshot, const DeltaAction* actions,
                                               uintptr_t actions_len,
                                               ExternResultHandleSharedCommitActionsIterator* out) {
  *out = commit_range_commits_with_snapshot(commit_range, engine, start_snapshot, actions,
                                            actions_len);
}

void kernel_commit_range_commits_next(void* iter, void* context, CommitActionVisitorFn visitor,
                                      ExternResultbool* out) {
  *out = commit_range_commits_next(iter, context, visitor);
}

/* Consumes builder on success and error; on success the caller owns the iterator. */
void kernel_commit_range_builder_into_commit_files(HandleExclusiveCommitRangeBuilder builder,
                                                   ExternResultHandleSharedCommitFilesIterator* out) {
  *out = commit_range_builder_into_commit_files(builder);
}

void kernel_commit_range_commit_files_next(void* iter, void* context, CommitFileVisitorFn visitor,
                                           ExternResultbool* out) {
  *out = commit_range_commit_files_next(iter, context, visitor);
}

void kernel_read_result_next(void* iter, void* context, EngineDataVisitorFn visitor,
                             ExternResultbool* out) {
  *out = read_result_next(iter, context, visitor);
}

void kernel_get_raw_arrow_data(void* engine_data, void* engine, ExternResultArrowFFIData* out) {
  *out = get_raw_arrow_data(engine_data, engine);
}

/* === UC committer FFI =====================================================
 *
 * CCommit passes CommitRequest by value (136 bytes), flattened via trampoline.
 * get_uc_committer / update_table_txn_builder_build_with_committer use @Out ExternResult thunks. */

typedef HandleExclusiveRustString (*CCommitFn)(
    const char* table_id_ptr, uintptr_t table_id_len, int32_t has_commit_info, int64_t version,
    int64_t timestamp, const char* file_name_ptr, uintptr_t file_name_len, int64_t file_size,
    int64_t file_modification_timestamp, int32_t has_latest_backfilled,
    int64_t latest_backfilled_version, int32_t has_metadata, int32_t has_protocol);

/* context is the Java delegate fn ptr (POSIX fn-ptr <-> void* round-trip). */
static OptionalValueHandleExclusiveRustString kernel_uc_commit_trampoline(NullableCvoid context,
                                                                          CommitRequest request) {
  CCommitFn java_cb = (CCommitFn)context;
  int32_t has_commit_info = (request.commit_info.tag == 0) ? 1 : 0;
  /* Read the union payload only when present. Pass zeroed fields otherwise so no
   * indeterminate pointer/int crosses to the Java delegate (it ignores them when the
   * presence flag is 0). */
  Commit ci = has_commit_info ? request.commit_info.some : (Commit){0};
  int32_t has_lbv = (request.latest_backfilled_version.tag == 0) ? 1 : 0;
  int64_t lbv = has_lbv ? request.latest_backfilled_version.some : 0;
  /* The flattened callback cannot carry metadata/protocol values, so forward only their
   * presence. The kernel does not populate them today -- catalog-managed ALTER TABLE is
   * rejected upstream -- but if a future kernel starts sending them, Java rejects the commit
   * (rather than ratifying a metadata/protocol change blind). When they become supported, add
   * the flattened value params here alongside these flags. */
  int32_t has_metadata = (request.metadata.tag == 0) ? 1 : 0;
  int32_t has_protocol = (request.protocol.tag == 0) ? 1 : 0;
  HandleExclusiveRustString err =
      java_cb(request.table_id.ptr, request.table_id.len, has_commit_info, ci.version, ci.timestamp,
              ci.file_name.ptr, ci.file_name.len, ci.file_size, ci.file_modification_timestamp,
              has_lbv, lbv, has_metadata, has_protocol);
  OptionalValueHandleExclusiveRustString out = {0};
  if (err == NULL) {
    out.tag = 1; /* None == success */
    out.some = NULL;
  } else {
    out.tag = 0; /* Some(error handle) */
    out.some = err;
  }
  return out;
}

HandleSharedFfiUCCommitClient kernel_get_uc_commit_client(CCommitFn java_cb) {
  return get_uc_commit_client((NullableCvoid)java_cb, kernel_uc_commit_trampoline);
}

void kernel_get_uc_committer(HandleSharedFfiUCCommitClient client, const char* table_id_ptr,
                             uintptr_t table_id_len, const char* catalog_ptr, uintptr_t catalog_len,
                             const char* schema_ptr, uintptr_t schema_len,
                             const char* table_name_ptr, uintptr_t table_name_len,
                             const ErrorAllocators* error_fn,
                             ExternResultHandleMutableCommitter* out) {
  KernelStringSlice table_id = {table_id_ptr, table_id_len};
  KernelStringSlice catalog = {catalog_ptr, catalog_len};
  KernelStringSlice schema = {schema_ptr, schema_len};
  KernelStringSlice table_name = {table_name_ptr, table_name_len};
  *out = get_uc_committer(client, table_id, catalog, schema, table_name, error_fn);
}

/* Consumes builder and committer on success and error; borrows engine and out. */
void kernel_update_table_txn_builder_build_with_committer(
    HandleExclusiveUpdateTableTransactionBuilder builder, void* engine,
    HandleMutableCommitter committer, ExternResultHandleExclusiveUpdateTableTransaction* out) {
  *out = update_table_txn_builder_build_with_committer(builder, engine, committer);
}

void kernel_snapshot_publish_with_committer(HandleSharedSnapshot snapshot,
                                            HandleMutableCommitter committer, void* engine,
                                            ExternResultHandleSharedSnapshot* out) {
  *out = snapshot_publish_with_committer(snapshot, committer, engine);
}

/* ----- plan-based engine construction -----
 *
 * get_plan_based_engine takes the fallback engine as OptionalValue<Handle> by
 * value (tag + pointer, 16 bytes). FFI cannot marshal a struct-by-value
 * parameter, so the thunk rebuilds it from a flat (has_fallback, fallback)
 * pair, mirroring kernel_get_earliest_commit's handling of OptionalValue<Version>.
 * When has_fallback == 0, OptionalValue::None is passed and the plan-based
 * engine returns an unsupported error for operations the plan path does not
 * implement. The plan_executor handle is consumed; the fallback (when present)
 * is only borrowed. Returns Handle<SharedExternEngine> (a plain pointer). */

void* kernel_get_plan_based_engine(void* plan_executor, int32_t has_fallback, void* fallback,
                                   const ErrorAllocators* allocate_error) {
  OptionalValueHandleSharedExternEngine opt;
  opt.tag = has_fallback ? 0 : 1;
  opt.some = has_fallback ? fallback : NULL;
  return get_plan_based_engine(plan_executor, opt, allocate_error);
}

/* === Metrics callback bridge ==============================================
 *
 * MetricsEventFn receives MetricEvent by value, which FFI cannot marshal
 * reliably. Keep a single C trampoline in this shim and flatten each variant
 * into scalar callback arguments while the borrowed event is valid.
 *
 * MetricEvent and its variant layouts come from the included cbindgen header.
 * Only the FFI-friendly scalar callback types and trampoline are handwritten.
 */

struct MetricCallbacks {
  LogSegmentLoadSuccessFn log_segment_load_success;
  LogSegmentLoadFailureFn log_segment_load_failure;
  ProtocolMetadataLoadSuccessFn protocol_metadata_load_success;
  ProtocolMetadataLoadFailureFn protocol_metadata_load_failure;
  SnapshotBuildSuccessFn snapshot_build_success;
  SnapshotBuildFailureFn snapshot_build_failure;
  TransactionCommitSuccessFn transaction_commit_success;
  TransactionCommitFailureFn transaction_commit_failure;
  DomainMetadataLoadSuccessFn domain_metadata_load_success;
  DomainMetadataLoadFailureFn domain_metadata_load_failure;
  SetTransactionLoadSuccessFn set_transaction_load_success;
  SetTransactionLoadFailureFn set_transaction_load_failure;
  CrcReadSuccessFn crc_read_success;
  CrcReadFailureFn crc_read_failure;
  JsonReadCompletedFn json_read_completed;
  ParquetReadCompletedFn parquet_read_completed;
  ScanMetadataCompletedFn scan_metadata_completed;
  StorageListCompletedFn storage_list_completed;
  StorageReadCompletedFn storage_read_completed;
  StorageCopyCompletedFn storage_copy_completed;
  CheckpointWriteSuccessFn checkpoint_write_success;
  CheckpointWriteFailureFn checkpoint_write_failure;
  ChecksumWriteSuccessFn checksum_write_success;
  ChecksumWriteFailureFn checksum_write_failure;
  LastCheckpointReadCompletedFn last_checkpoint_read_completed;
  ScanPlanGenerationCompletedFn scan_plan_generation_completed;
};

static struct MetricCallbacks callbacks;

enum MetricCallbackState {
  MetricCallbacksUnregistered,
  MetricCallbacksRegistering,
  MetricCallbacksRegistered,
};

static _Atomic enum MetricCallbackState callback_state = MetricCallbacksUnregistered;

/* The caller-supplied correlation ID of a metric event, flattened for the Java callbacks. An absent
 * ID is reported as (NULL, 0); the payload of a `None` value is unspecified and is never read. */
static const char* metric_correlation_ptr(const MetricContext* ctx) {
  return ctx->correlation_id.tag == SomeKernelStringSlice ? ctx->correlation_id.some.ptr : NULL;
}

static uintptr_t metric_correlation_len(const MetricContext* ctx) {
  return ctx->correlation_id.tag == SomeKernelStringSlice ? ctx->correlation_id.some.len : 0;
}

static void kernel_metrics_trampoline(struct MetricEvent event) {
  if (atomic_load_explicit(&callback_state, memory_order_acquire) != MetricCallbacksRegistered) {
    return;
  }

  switch (event.tag) {
    case MetricEventLogSegmentLoadSuccess: {
      const LogSegmentLoadSuccess* metric = &event.log_segment_load_success;
      callbacks.log_segment_load_success(
          metric->table_type, metric->load_type, metric->duration_ns, metric->num_commit_files,
          metric->num_checkpoint_files, metric->num_compaction_files, metric->has_crc ? 1 : 0,
          metric->crc_versions_behind, &metric->ctx.operation_id,
          metric_correlation_ptr(&metric->ctx), metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventLogSegmentLoadFailure: {
      const LogSegmentLoadFailure* metric = &event.log_segment_load_failure;
      callbacks.log_segment_load_failure(
          metric->table_type, metric->load_type, metric->duration_ns, &metric->ctx.operation_id,
          metric_correlation_ptr(&metric->ctx), metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventProtocolMetadataLoadSuccess: {
      const ProtocolMetadataLoadSuccess* metric = &event.protocol_metadata_load_success;
      callbacks.protocol_metadata_load_success(
          metric->table_type, metric->load_type, metric->source, metric->duration_ns,
          &metric->ctx.operation_id, metric_correlation_ptr(&metric->ctx),
          metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventProtocolMetadataLoadFailure: {
      const ProtocolMetadataLoadFailure* metric = &event.protocol_metadata_load_failure;
      callbacks.protocol_metadata_load_failure(
          metric->table_type, metric->load_type, metric->duration_ns, &metric->ctx.operation_id,
          metric_correlation_ptr(&metric->ctx), metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventSnapshotBuildSuccess: {
      const SnapshotBuildSuccess* metric = &event.snapshot_build_success;
      callbacks.snapshot_build_success(metric->table_type, metric->load_type, metric->duration_ns,
                                       metric->version, &metric->ctx.operation_id,
                                       metric_correlation_ptr(&metric->ctx),
                                       metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventSnapshotBuildFailure: {
      const SnapshotBuildFailure* metric = &event.snapshot_build_failure;
      callbacks.snapshot_build_failure(
          metric->table_type, metric->load_type, metric->duration_ns, &metric->ctx.operation_id,
          metric_correlation_ptr(&metric->ctx), metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventTransactionCommitSuccess: {
      const TransactionCommitSuccess* metric = &event.transaction_commit_success;
      callbacks.transaction_commit_success(
          metric->table_type, metric->num_add_files, metric->num_remove_files,
          metric->num_dv_updates, metric->add_files_bytes, metric->remove_files_bytes,
          metric->prepare_duration_ns, metric->committer_duration_ns, metric->total_duration_ns);
      return;
    }
    case MetricEventTransactionCommitFailure: {
      const TransactionCommitFailure* metric = &event.transaction_commit_failure;
      callbacks.transaction_commit_failure(metric->table_type, metric->reason);
      return;
    }
    case MetricEventDomainMetadataLoadSuccess: {
      const DomainMetadataLoadSuccess* metric = &event.domain_metadata_load_success;
      callbacks.domain_metadata_load_success(
          metric->from_cache ? 1 : 0, metric->num_domains_returned, metric->duration_ns,
          &metric->ctx.operation_id, metric_correlation_ptr(&metric->ctx),
          metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventDomainMetadataLoadFailure:
      callbacks.domain_metadata_load_failure(
          &event.domain_metadata_load_failure.ctx.operation_id,
          metric_correlation_ptr(&event.domain_metadata_load_failure.ctx),
          metric_correlation_len(&event.domain_metadata_load_failure.ctx));
      return;
    case MetricEventSetTransactionLoadSuccess: {
      const SetTransactionLoadSuccess* metric = &event.set_transaction_load_success;
      callbacks.set_transaction_load_success(metric->from_cache ? 1 : 0, metric->found ? 1 : 0,
                                             metric->duration_ns);
      return;
    }
    case MetricEventSetTransactionLoadFailure:
      callbacks.set_transaction_load_failure();
      return;
    case MetricEventCheckpointWriteSuccess: {
      const CheckpointWriteSuccess* m = &event.checkpoint_write_success;
      CheckpointWriteStats s = m->outcome.tag == CheckpointWriteOutcomeWritten
                                   ? m->outcome.written.stats
                                   : (CheckpointWriteStats){0};
      callbacks.checkpoint_write_success(m->outcome.tag, m->mode, s.size_in_bytes, s.num_add_files,
                                         s.num_remove_files, s.num_actions, s.num_sidecars,
                                         m->duration_ns);
      return;
    }
    case MetricEventCheckpointWriteFailure:
      callbacks.checkpoint_write_failure(event.checkpoint_write_failure.mode,
                                         event.checkpoint_write_failure.duration_ns);
      return;
    case MetricEventChecksumWriteSuccess: {
      const ChecksumWriteSuccess* m = &event.checksum_write_success;
      uint64_t bytes =
          m->outcome.tag == ChecksumWriteOutcomeWritten ? m->outcome.written.bytes_written : 0;
      callbacks.checksum_write_success(m->outcome.tag, m->resolution_mode, bytes, m->duration_ns);
      return;
    }
    case MetricEventChecksumWriteFailure:
      callbacks.checksum_write_failure(event.checksum_write_failure.resolution_mode,
                                       event.checksum_write_failure.duration_ns);
      return;
    case MetricEventLastCheckpointReadCompleted:
      callbacks.last_checkpoint_read_completed(
          event.last_checkpoint_read_completed.outcome,
          event.last_checkpoint_read_completed.duration_ns,
          &event.last_checkpoint_read_completed.ctx.operation_id,
          metric_correlation_ptr(&event.last_checkpoint_read_completed.ctx),
          metric_correlation_len(&event.last_checkpoint_read_completed.ctx));
      return;
    case MetricEventCrcReadSuccess: {
      const CrcReadSuccess* metric = &event.crc_read_success;
      callbacks.crc_read_success(metric->bytes_read, metric->duration_ns, &metric->ctx.operation_id,
                                 metric_correlation_ptr(&metric->ctx),
                                 metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventCrcReadFailure:
      callbacks.crc_read_failure(&event.crc_read_failure.ctx.operation_id,
                                 metric_correlation_ptr(&event.crc_read_failure.ctx),
                                 metric_correlation_len(&event.crc_read_failure.ctx));
      return;
    case MetricEventJsonReadCompleted: {
      const JsonReadCompleted* metric = &event.json_read_completed;
      callbacks.json_read_completed(metric->num_files, metric->bytes_read);
      return;
    }
    case MetricEventParquetReadCompleted: {
      const ParquetReadCompleted* metric = &event.parquet_read_completed;
      callbacks.parquet_read_completed(metric->num_files, metric->bytes_read);
      return;
    }
    case MetricEventScanMetadataCompleted: {
      const ScanMetadataCompleted* metric = &event.scan_metadata_completed;
      callbacks.scan_metadata_completed(
          metric->table_type, metric->duration_ns, metric->num_add_files_seen,
          metric->num_add_files_seen_from_delta_files, metric->num_selected_add_files,
          metric->selected_add_files_bytes, metric->num_remove_files_seen_from_delta_files,
          metric->num_non_file_actions, metric->num_predicate_filtered, metric->peak_hash_set_size,
          metric->dedup_visitor_time_ns, metric->action_transform_time_ns,
          metric->predicate_eval_time_ns, &metric->ctx.operation_id,
          metric_correlation_ptr(&metric->ctx), metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventScanPlanGenerationCompleted: {
      const ScanPlanReport* metric = &event.scan_plan_generation_completed;
      callbacks.scan_plan_generation_completed(
          metric->outcome, metric->duration_ns, metric->num_plan_nodes, metric->total_json_bytes,
          metric->total_parquet_bytes, &metric->ctx.operation_id,
          metric_correlation_ptr(&metric->ctx), metric_correlation_len(&metric->ctx));
      return;
    }
    case MetricEventStorageListCompleted: {
      const StorageListCompleted* metric = &event.storage_list_completed;
      callbacks.storage_list_completed(metric->duration_ns, metric->num_files);
      return;
    }
    case MetricEventStorageReadCompleted: {
      const StorageReadCompleted* metric = &event.storage_read_completed;
      callbacks.storage_read_completed(metric->duration_ns, metric->num_files, metric->bytes_read);
      return;
    }
    case MetricEventStorageCopyCompleted: {
      const StorageCopyCompleted* metric = &event.storage_copy_completed;
      callbacks.storage_copy_completed(metric->duration_ns);
      return;
    }
    default:
      return;
  }
}

bool kernel_enable_metrics_reporting(
    LogSegmentLoadSuccessFn log_segment_load_success,
    LogSegmentLoadFailureFn log_segment_load_failure,
    ProtocolMetadataLoadSuccessFn protocol_metadata_load_success,
    ProtocolMetadataLoadFailureFn protocol_metadata_load_failure,
    SnapshotBuildSuccessFn snapshot_build_success, SnapshotBuildFailureFn snapshot_build_failure,
    TransactionCommitSuccessFn transaction_commit_success,
    TransactionCommitFailureFn transaction_commit_failure,
    DomainMetadataLoadSuccessFn domain_metadata_load_success,
    DomainMetadataLoadFailureFn domain_metadata_load_failure,
    SetTransactionLoadSuccessFn set_transaction_load_success,
    SetTransactionLoadFailureFn set_transaction_load_failure, CrcReadSuccessFn crc_read_success,
    CrcReadFailureFn crc_read_failure, JsonReadCompletedFn json_read_completed,
    ParquetReadCompletedFn parquet_read_completed, ScanMetadataCompletedFn scan_metadata_completed,
    StorageListCompletedFn storage_list_completed, StorageReadCompletedFn storage_read_completed,
    StorageCopyCompletedFn storage_copy_completed,
    CheckpointWriteSuccessFn checkpoint_write_success,
    CheckpointWriteFailureFn checkpoint_write_failure,
    ChecksumWriteSuccessFn checksum_write_success, ChecksumWriteFailureFn checksum_write_failure,
    LastCheckpointReadCompletedFn last_checkpoint_read_completed,
    ScanPlanGenerationCompletedFn scan_plan_generation_completed) {
  if (log_segment_load_success == NULL || log_segment_load_failure == NULL ||
      protocol_metadata_load_success == NULL || protocol_metadata_load_failure == NULL ||
      snapshot_build_success == NULL || snapshot_build_failure == NULL ||
      transaction_commit_success == NULL || transaction_commit_failure == NULL ||
      domain_metadata_load_success == NULL || domain_metadata_load_failure == NULL ||
      set_transaction_load_success == NULL || set_transaction_load_failure == NULL ||
      crc_read_success == NULL || crc_read_failure == NULL || json_read_completed == NULL ||
      parquet_read_completed == NULL || scan_metadata_completed == NULL ||
      storage_list_completed == NULL || storage_read_completed == NULL ||
      storage_copy_completed == NULL || checkpoint_write_success == NULL ||
      checkpoint_write_failure == NULL || checksum_write_success == NULL ||
      checksum_write_failure == NULL || last_checkpoint_read_completed == NULL ||
      scan_plan_generation_completed == NULL) {
    return false;
  }

  enum MetricCallbackState expected = MetricCallbacksUnregistered;
  // Reserve initialization before writing the shared table so concurrent registrations cannot
  // race, then release-publish the completed table before native threads can invoke callbacks.
  if (!atomic_compare_exchange_strong_explicit(&callback_state, &expected,
                                               MetricCallbacksRegistering, memory_order_acq_rel,
                                               memory_order_acquire)) {
    return false;
  }

  callbacks = (struct MetricCallbacks){
      log_segment_load_success,
      log_segment_load_failure,
      protocol_metadata_load_success,
      protocol_metadata_load_failure,
      snapshot_build_success,
      snapshot_build_failure,
      transaction_commit_success,
      transaction_commit_failure,
      domain_metadata_load_success,
      domain_metadata_load_failure,
      set_transaction_load_success,
      set_transaction_load_failure,
      crc_read_success,
      crc_read_failure,
      json_read_completed,
      parquet_read_completed,
      scan_metadata_completed,
      storage_list_completed,
      storage_read_completed,
      storage_copy_completed,
      checkpoint_write_success,
      checkpoint_write_failure,
      checksum_write_success,
      checksum_write_failure,
      last_checkpoint_read_completed,
      scan_plan_generation_completed,
  };
  atomic_store_explicit(&callback_state, MetricCallbacksRegistered, memory_order_release);
  if (!enable_metrics_reporting(kernel_metrics_trampoline)) {
    atomic_store_explicit(&callback_state, MetricCallbacksUnregistered, memory_order_release);
    return false;
  }
  return true;
}

/* Borrows snapshot and engine; copies the result without retaining callback storage. */
void kernel_snapshot_checkpoint_info(HandleSharedSnapshot snapshot, HandleSharedExternEngine engine,
                                     NullableCvoid context, CheckpointInfoVisitor visitor,
                                     ExternResultbool* out) {
  *out = snapshot_checkpoint_info(snapshot, engine, context, visitor);
}
