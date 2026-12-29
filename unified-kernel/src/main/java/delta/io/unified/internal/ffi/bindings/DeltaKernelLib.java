package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Out;
import jnr.ffi.byref.IntByReference;
import jnr.ffi.byref.LongLongByReference;
import jnr.ffi.types.size_t;

/**
 * FFI binding to {@code libdelta_kernel_ffi.so}. Declares the JVM-side
 * surface of the kernel symbols the FFI backend invokes.
 *
 * <p>Loaded via
 * {@code LibraryLoader.create(DeltaKernelLib.class).load(absolutePath)} -- FFI
 * generates a runtime proxy that invokes the matching {@code extern "C"} symbols
 * in the loaded library.
 *
 * <p>Many entries bind wrappers in {@code native-ffi/kernel_helpers.c}. The
 * kernel returns {@code ExternResult<T>} structs by value (16+ bytes), and
 * FFI 2.2.16's {@code StructByReferenceFromNativeConverter} treats every
 * struct return as a single 8-byte pointer pulled from RAX, mis-marshalling
 * tag/body. Each {@code kernel_<symbol>} below is a thin C thunk that converts the
 * by-value return into a caller-allocated {@code @Out} struct argument FFI
 * marshals correctly.
 *
 * <p>To update this hand-maintained interface, run {@code native-ffi/codegen/kernel_codegen.py}
 * with the generated C header and a temporary output directory. Compare the generated declarations
 * with this interface and apply the relevant changes, preserving shim entry points and ownership
 * comments.
 *
 * <p>The kernel passes {@code struct KernelStringSlice path} by value at the C
 * boundary. FFI marshals native structure parameters by-reference
 * (pointer), which would make the kernel read garbage out of the (ptr, len)
 * registers. The slice is declared as two separate {@code (Pointer, long)}
 * parameters so the System V x86_64 ABI lands a 16-byte (pointer, integer)
 * struct in the 2 integer registers the kernel expects, bypassing FFI's struct
 * marshalling. Use {@link FfiScope#allocUtf8} to materialize the buffer
 * before each call -- the scope must outlive the kernel call, otherwise the
 * slice points at freed memory.
 */
public interface DeltaKernelLib {

    /**
     * Register the process-global synchronous Rust call-frame callback.
     *
     * <p>The kernel accepts only one callback for the library lifetime. The caller must retain a
     * strong reference to {@code callback}. The C helper flattens Rust's by-value tagged
     * {@code FrameEvent} before invoking Java.
     */
    boolean kernel_enable_frame_reporting(FrameEventFn callback);

    /** Installs a process-global log callback, flattening the borrowed by-value Event. */
    boolean kernel_enable_event_tracing(LogEventFn callback, int maxLevel);

    /**
     * Allocate a kernel-owned {@code ExclusiveRustString} from the engine-supplied bytes; the
     * resulting handle is what the engine stuffs into an {@code EngineExecError} message field.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn allocate_kernel_string(
     *         kernel_str: KernelStringSlice,
     *         error_fn: *const ErrorAllocators,
     *     ) -> ExternResult<Handle<ExclusiveRustString>> {}
     * }
     * {@snippet lang=c :
     *     void kernel_allocate_kernel_string(const char *slice_ptr, uintptr_t slice_len,
     *                                     const ErrorAllocators *error_fn,
     *                                     ExternResultHandleExclusiveRustString *out);
     * }
     */
    void kernel_allocate_kernel_string(Pointer slice_ptr, long slice_len,
                                    Pointer error_fn,
                                    @Out ExternResultHandleExclusiveRustString out);

    /**
     * Allocate a kernel-owned {@code ExclusiveRustBytes} by copying the engine-supplied
     * bytes into kernel memory.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn allocate_kernel_bytes(
     *         bytes: KernelBytesSlice,
     *     ) -> Handle<ExclusiveRustBytes> {}
     * }
     * {@snippet lang=c :
     *     void *kernel_allocate_kernel_bytes(const uint8_t *slice_ptr, uintptr_t slice_len);
     * }
     *
     * @return a {@code Handle<ExclusiveRustBytes>} as a raw {@link Pointer}
     */
    Pointer kernel_allocate_kernel_bytes(Pointer slice_ptr, long slice_len);

    /**
     * Allocate a kernel default-engine bound to {@code path}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_default_engine(
     *         path: KernelStringSlice,
     *         allocate_error: *const ErrorAllocators,
     *     ) -> ExternResult<Handle<SharedExternEngine>> {}
     * }
     * {@snippet lang=c :
     *     void kernel_get_default_engine(const char *path_ptr, uintptr_t path_len,
     *                                  const ErrorAllocators *err,
     *                                  ExternResultHandleSharedExternEngine *out);
     * }
     */
    void kernel_get_default_engine(Pointer path_ptr, long path_len,
                                Pointer error_fn,
                                @Out ExternResultHandleSharedExternEngine out);

    /**
     * Allocate an engine builder for {@code path}. Caller stages cloud / FS
     * options via {@link #kernel_set_builder_option} and then consumes the
     * builder via {@link #kernel_engine_builder_build}.
     *
     * <p>The {@code error_fn} is captured by Rust into the resulting
     * engine's vtable: subsequent FFI calls that surface an error route
     * through this same callback. The caller must keep {@code error_fn}
     * (and the scope owning its error allocator table and result buffer) alive for the
     * lifetime of the engine that {@link #kernel_engine_builder_build} returns.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_engine_builder(
     *         path: KernelStringSlice,
     *         allocate_error: *const ErrorAllocators,
     *     ) -> ExternResult<Handle<ExclusiveEngineBuilder>> {}
     * }
     */
    void kernel_get_engine_builder(Pointer path_ptr, long path_len,
                                Pointer error_fn,
                                @Out ExternResultHandleMutableFfiEngineBuilder out);

    /**
     * Stage a {@code (key, value)} option on the engine builder. This call consumes the builder
     * and returns its replacement on success. On error, native code drops the builder. Key and
     * value buffers need only remain valid for this call.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn builder_with_option(
     *         builder: Handle<ExclusiveEngineBuilder>,
     *         key: KernelStringSlice,
     *         value: KernelStringSlice,
     *     ) -> ExternResult<Handle<ExclusiveEngineBuilder>> {}
     * }
     */
    void kernel_set_builder_option(Pointer builder,
                                Pointer key_ptr, long key_len,
                                Pointer value_ptr, long value_len,
                                @Out ExternResultHandleMutableFfiEngineBuilder out);

    /**
     * Select a multi-threaded executor with explicit worker and blocking-thread limits.
     * Zero selects Tokio's default for the corresponding limit.
     *
     * <p>Consumes the builder and directly returns its replacement handle. The caller must not
     * reuse or free the input handle after this call returns.
     */
    Pointer builder_with_multithreaded_executor(
        Pointer builder, @size_t long workerThreads, @size_t long maxBlockingThreads);

    /**
     * Consume the engine builder and return a fully-configured engine handle.
     * Native code consumes the builder on success and error, so the caller must
     * not reuse or free it after this call returns. Errors flow through the
     * error allocators captured by {@link #kernel_get_engine_builder}.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn builder_build(
     *         builder: Handle<ExclusiveEngineBuilder>,
     *     ) -> ExternResult<Handle<SharedExternEngine>> {}
     * }
     */
    void kernel_engine_builder_build(Pointer builder,
                                  @Out ExternResultHandleSharedExternEngine out);

    /**
     * Select the REST object-store backend on an engine builder. {@code endpoint_config}
     * points at a caller-built {@code CRestEndpointConfig} (13 contiguous
     * {@link KernelStringSlice}, 208 bytes). The kernel copies the strings, so the
     * backing buffers only need to live across this call.
     *
     * <p>This call consumes the builder and returns its replacement on success. On error, native
     * code drops the builder. A non-null {@code callback} and {@code context} must remain valid for
     * the engine lifetime, and the callback must permit concurrent invocation from any thread.
     * Static auth passes nulls and supplies {@code header.<Name>} builder options via
     * {@link #kernel_set_builder_option} instead.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn builder_with_rest_object_store(
     *         builder: Handle<ExclusiveEngineBuilder>,
     *         endpoint_config: *const CRestEndpointConfig,
     *         callback: Option<CAuthHeaderCallback>,
     *         context: NullableCvoid,
     *     ) -> ExternResult<Handle<ExclusiveEngineBuilder>> {}
     * }
     * {@snippet lang=c :
     *     void kernel_set_builder_rest_object_store(void *builder, const void *endpoint_config,
     *                                            CAuthHeaderCallback callback, void *context,
     *                                            ExternResultbool *out);
     * }
     */
    void kernel_set_builder_rest_object_store(Pointer builder,
                                           Pointer endpoint_config,
                                           Pointer callback,
                                           Pointer context,
                                           @Out ExternResultHandleMutableFfiEngineBuilder out);

    /**
     * Consume and release an engine builder without building an engine. The handle must not be
     * used or freed again after this call.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn free_engine_builder(
     *         builder: Handle<ExclusiveEngineBuilder>,
     *     ) {}
     * }
     */
    void free_engine_builder(Pointer builder);

    /**
     * Release a {@code Handle<SharedExternEngine>}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_engine(engine: Handle<SharedExternEngine>) {} }
     */
    void free_engine(Pointer engine);

    /**
     * Open a snapshot builder for {@code path}; the builder records the
     * table path and engine until {@link #kernel_snapshot_builder_build} consumes it.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_snapshot_builder(
     *         path: KernelStringSlice,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {}
     * }
     */
    void kernel_get_snapshot_builder(Pointer path_ptr, long path_len,
                                  Pointer engine,
                                  @Out ExternResultHandleMutableFfiSnapshotBuilder out);

    /**
     * Consume a snapshot builder to materialize a snapshot.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_builder_build(
     *         builder: Handle<ExclusiveSnapshotBuilder>,
     *     ) -> ExternResult<Handle<SharedSnapshot>> {}
     * }
     */
    void kernel_snapshot_builder_build(Pointer builder,
                                    @Out ExternResultHandleSharedSnapshot out);

    /** Consumes the snapshot builder on success and error; copies the borrowed UTF-8 ID. */
    void kernel_snapshot_builder_with_correlation_id(
            Pointer builder,
            Pointer idPtr,
            long idLen,
            @Out ExternResultHandleMutableFfiSnapshotBuilder out);

    /**
     * Publish unpublished catalog commits on a catalog-managed snapshot.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_publish_with_committer(
     *         snapshot: Handle<SharedSnapshot>,
     *         committer: Handle<MutableCommitter>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<SharedSnapshot>> {}
     * }
     */
    void kernel_snapshot_publish_with_committer(Pointer snapshot, Pointer committer, Pointer engine,
                                             @Out ExternResultHandleSharedSnapshot out);

    /**
     * Release an unconsumed snapshot builder.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn free_snapshot_builder(
     *         builder: Handle<ExclusiveSnapshotBuilder>,
     *     ) {}
     * }
     */
    void free_snapshot_builder(Pointer builder);

    /**
     * Pin a specific table version on the snapshot builder. Direct kernel call
     * (no ExternResult); the kernel never validates the version here --
     * materialization happens in {@link #kernel_snapshot_builder_build}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_builder_with_version(
     *         builder: Handle<ExclusiveSnapshotBuilder>,
     *         version: Version,
     *     ) -> Handle<ExclusiveSnapshotBuilder> {}
     * }
     */
    Pointer snapshot_builder_with_version(Pointer builder, long version);

    /**
     * Consume and replace a snapshot builder after setting its stale CRC replay mode. The C
     * helper constructs the by-value {@code FfiIncrementalReplay} discriminated union.
     *
     * @param modeTag 0 disables replay, 1 uses {@code maxCommits}, and 2 allows unlimited replay
     * @param maxCommits unsigned commit budget, used only for mode 1
     */
    Pointer kernel_snapshot_builder_with_incremental_crc_replay(
        Pointer builder, int modeTag, long maxCommits);

    /**
     * Pin max catalog version on the snapshot builder (catalog-managed tables).
     * Like {@link #snapshot_builder_with_version}, consumes and replaces the builder handle.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_builder_with_max_catalog_version(
     *         builder: Handle<ExclusiveSnapshotBuilder>,
     *         max_catalog_version: Version,
     *     ) -> Handle<ExclusiveSnapshotBuilder> {}
     * }
     */
    Pointer snapshot_builder_with_max_catalog_version(Pointer builder, long version);

    /**
     * Pin a log tail on the snapshot builder (catalog-managed tables). The shim
     * builds the {@code LogPathArray} locally from flattened (paths, count).
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_builder_with_log_tail(
     *         builder: Handle<ExclusiveSnapshotBuilder>,
     *         log_tail: LogPathArray,
     *     ) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {}
     * }
     */
    void kernel_snapshot_builder_set_log_tail(Pointer builder,
                                           Pointer paths_ptr,
                                           long paths_len,
                                           @Out ExternResultHandleMutableFfiSnapshotBuilder out);

    /**
     * Copy a complete typed snapshot hint into a path-based snapshot builder.
     * The shim converts Kernel's by-value result into {@code out}.
     *
     * @param builder builder handle consumed by the call
     * @param snapshot_hint pointer to an {@code FfiSnapshotHint}
     * @param out caller-allocated result
     */
    void kernel_snapshot_builder_set_snapshot_hint(
        Pointer builder,
        Pointer snapshot_hint,
        @Out ExternResultHandleMutableFfiSnapshotBuilder out);

    /**
     * Borrows the snapshot and engine; invokes the visitor once on success without I/O.
     * All callback pointers expire when the visitor returns. Errors do not invoke the visitor.
     */
    void kernel_snapshot_to_snapshot_hint(
        Pointer snapshot,
        Pointer engine,
        Pointer context,
        SnapshotHintVisitor visitor,
        @Out ExternResultBool out);

    /**
     * Open a snapshot builder seeded from {@code prev_snapshot}'s state -- e.g.
     * to bump to a newer version against the same kernel state.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_snapshot_builder_from(
     *         prev_snapshot: Handle<SharedSnapshot>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveSnapshotBuilder>> {}
     * }
     */
    void kernel_get_snapshot_builder_from(Pointer prev_snapshot, Pointer engine,
                                       @Out ExternResultHandleMutableFfiSnapshotBuilder out);

    /**
     * Release a {@code Handle<SharedSnapshot>}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_snapshot(snapshot: Handle<SharedSnapshot>) {} }
     */
    void free_snapshot(Pointer snapshot);

    /**
     * @return Delta table version of the given snapshot.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn version(snapshot: Handle<SharedSnapshot>) -> i64 {}
     * }
     */
    long version(Pointer snapshot);

    /**
     * Resolve the snapshot's normalized table-root URI. The kernel calls back into
     * the engine via {@code AllocateStringFn} with the URI as a slice; the engine
     * captures the bytes and the kernel returns the engine-allocated pointer (which
     * we discard for this use case). The root is the canonicalized {@code file://}
     * (or object-store) URL the kernel resolved the table path to.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_table_root(
     *         snapshot: Handle<SharedSnapshot>,
     *         allocate_fn: AllocateStringFn,
     *     ) -> NullableCvoid {}
     * }
     */
    Pointer snapshot_table_root(Pointer snapshot, AllocateStringFn allocate_fn);

    /** Borrows both handles; writes the optional type after successful discovery. */
    void kernel_snapshot_checkpoint_type(Pointer snapshot, Pointer engine,
        OptionalValueFfiSelectedCheckpointType value, ExternResultBool out);

    /** Borrows snapshot and engine; writes the by-value native result into out. */
    void kernel_snapshot_log_segment_stats(Pointer snapshot, Pointer engine,
                                          @Out ExternResultFfiLogSegmentStats out);

    /**
     * Read the snapshot's commit timestamp (ms since epoch).
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_timestamp(
     *         snapshot: Handle<SharedSnapshot>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<i64> {}
     * }
     */
    void kernel_snapshot_timestamp(Pointer snapshot, Pointer engine,
                                @Out ExternResulti64 out);

    /**
     * Borrows snapshot, engine, and correlation bytes; flattens the optional watermark into
     * {@code out} and {@code hasValue}.
     */
    void kernel_snapshot_row_tracking_high_water_mark_with_correlation_id(Pointer snapshot,
        Pointer engine, Pointer correlationId, long correlationIdLen, @Out ExternResulti64 out,
        @Out IntByReference hasValue);

    /**
     * Read the snapshot's CRC-derived file-level statistics. Takes no engine and
     * performs no I/O -- it reads the CRC the snapshot already resolved. The result
     * is {@code None} when no CRC is resolved at this version or its CRC does not
     * carry complete file stats; there is no error variant.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_file_stats(
     *         snapshot: Handle<SharedSnapshot>,
     *     ) -> OptionalValue<FfiFileStats> {}
     * }
     */
    void kernel_snapshot_file_stats(Pointer snapshot,
                                 @Out OptionalValueFfiFileStats out);

    /**
     * Visit the optional file-size histogram from the snapshot's resolved CRC.
     *
     * <p>The shim flattens the three by-value {@code KernelI64Slice} callback arguments into
     * pointer/length pairs and returns the optional bin count through {@code hasValue} and
     * {@code numBins}. A {@code hasValue} of zero means the CRC has no histogram.
     */
    void kernel_visit_file_size_histogram(
            Pointer snapshot,
            Pointer context,
            FileSizeHistogramVisitor visitor,
            @Out IntByReference hasValue,
            @Out LongLongByReference numBins);

    /**
     * Read the metadata configuration for a domain via the engine's
     * {@code AllocateStringFn}. The kernel calls {@code allocate_fn} with the
     * metadata string slice (or never, if the domain is absent); the engine
     * captures the bytes Java-side and discards the surrounding return.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_domain_metadata(
     *         snapshot: Handle<SharedSnapshot>,
     *         domain: KernelStringSlice,
     *         engine: Handle<SharedExternEngine>,
     *         allocate_fn: AllocateStringFn,
     *     ) -> ExternResult<NullableCvoid> {}
     * }
     */
    void kernel_get_domain_metadata(Pointer snapshot,
                                 Pointer domain_ptr, long domain_len,
                                 Pointer engine,
                                 AllocateStringFn allocate_fn,
                                 @Out ExternResultNullableCvoid out);

    /**
     * Visits active domains with caller correlation. All inputs and callback slices are borrowed;
     * copy callback values that must outlive the call. Returns an error if domain loading fails.
     */
    void kernel_visit_domain_metadata(Pointer snapshot,
                                   Pointer engine,
                                   Pointer context,
                                   DomainMetadataVisitor visitor,
        Pointer correlationId, long correlationIdLen,
                                   @Out ExternResultBool out);

    /**
     * Read the latest committed {@code SetTransaction} version for an
     * {@code app_id} on this snapshot. The kernel returns
     * {@code ExternResult<OptionalValue<i64>>}; the shim flattens it into a
     * 16-byte {@link ExternResulti64} out-param plus a {@code has_value} flag
     * ({@code 1} = present, {@code 0} = the app_id has no committed
     * transaction). On the ERR path {@code has_value} is {@code 0} and
     * {@code out.body} carries the opaque error pointer.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_app_id_version(
     *         snapshot: Handle<SharedSnapshot>,
     *         app_id: KernelStringSlice,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<OptionalValue<i64>> {}
     * }
     */
    void kernel_get_app_id_version(Pointer snapshot,
                                Pointer app_id_ptr, long app_id_len,
                                Pointer engine,
                                @Out ExternResulti64 out,
                                @Out IntByReference has_value);

    /**
     * Earliest commit version available in the table's {@code _delta_log/}
     * directory. The shim packs the {@code OptionalValue<Version>} ratified
     * version into a flat {@code (has_ratified, ratified_version)} pair and the
     * {@code FfiHistoryCommitType} into an int ({@code 0 = Published},
     * {@code 1 = Recreatable}) so FFI never marshals those by-value aggregates.
     * Errors flow through the engine's error allocators (this
     * entry point takes no per-call error callback).
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_earliest_commit(
     *         engine: Handle<SharedExternEngine>,
     *         log_root: KernelStringSlice,
     *         earliest_ratified_commit_version: OptionalValue<Version>,
     *         commit_type: FfiHistoryCommitType,
     *     ) -> ExternResult<Version> {}
     * }
     * {@snippet lang=c :
     *     void kernel_get_earliest_commit(void *engine,
     *                                  const char *log_root_ptr, uintptr_t log_root_len,
     *                                  int32_t has_ratified, uint64_t ratified_version,
     *                                  int32_t commit_type,
     *                                  ExternResultVersion *out);
     * }
     */
    void kernel_get_earliest_commit(Pointer engine,
                                 Pointer log_root_ptr, long log_root_len,
                                 int has_ratified, long ratified_version,
                                 int commit_type,
                                 @Out ExternResultVersion out);

    /**
     * Latest commit (version + timestamp) whose timestamp is at or before {@code timestamp} (ms since epoch).
     * {@code commit_type} selects {@code Published} (0, any logged version) vs
     * {@code Recreatable} (1, only fully reconstructable versions). The result
     * {@code FfiCommitAt} is returned via the {@code @Out ExternResultFfiCommitAt}
     * shim param because FFI cannot consume the by-value ExternResult return.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn latest_version_as_of(
     *         snapshot: Handle<SharedSnapshot>,
     *         engine: Handle<SharedExternEngine>,
     *         timestamp: i64,
     *         commit_type: FfiHistoryCommitType,
     *     ) -> ExternResult<FfiCommitAt> {}
     * }
     * {@snippet lang=c :
     *     void kernel_latest_version_as_of(void *snapshot, void *engine, int64_t timestamp,
     *                                   int32_t commit_type, ExternResultFfiCommitAt *out);
     * }
     */
    void kernel_latest_version_as_of(Pointer snapshot, Pointer engine, long timestamp,
                                  int commit_type, @Out ExternResultFfiCommitAt out);

    /**
     * First commit (version + timestamp) whose timestamp is at or after {@code timestamp} (ms since epoch).
     * {@code commit_type} selects {@code Published} (0, any logged commit version) vs
     * {@code Recreatable} (1, only fully reconstructable versions). The result
     * {@code FfiCommitAt} is returned via the {@code @Out ExternResultFfiCommitAt}
     * shim param because FFI cannot consume the by-value ExternResult return.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn first_version_after(
     *         snapshot: Handle<SharedSnapshot>,
     *         engine: Handle<SharedExternEngine>,
     *         timestamp: i64,
     *         commit_type: FfiHistoryCommitType,
     *     ) -> ExternResult<FfiCommitAt> {}
     * }
     * {@snippet lang=c :
     *     void kernel_first_version_after(void *snapshot, void *engine, int64_t timestamp,
     *                                  int32_t commit_type, ExternResultFfiCommitAt *out);
     * }
     */
    void kernel_first_version_after(Pointer snapshot, Pointer engine, long timestamp,
                                 int commit_type, @Out ExternResultFfiCommitAt out);

    /** Borrows the snapshot and delivers all segment metadata in one callback. */
    void snapshot_log_segment(Pointer snapshot, Pointer context, LogSegmentVisitor visitor);

    /**
     * @return a {@code HandleSharedProtocol} the caller must release with
     *     {@link #free_protocol(Pointer)}. The kernel returns this directly (not
     *     wrapped in an ExternResult), so no shim is needed.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn snapshot_get_protocol(
     *         snapshot: Handle<SharedSnapshot>,
     *     ) -> Handle<SharedProtocol> {}
     * }
     */
    Pointer snapshot_get_protocol(Pointer snapshot);

    /**
     * Release a {@code HandleSharedProtocol} previously returned by the kernel.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_protocol(protocol: Handle<SharedProtocol>) {} }
     */
    void free_protocol(Pointer protocol);

    /**
     * Walk a protocol with two visitor callbacks. {@code visit_versions} fires once
     * with min-reader / min-writer; {@code visit_feature} fires once per protocol
     * feature. Both callbacks must be non-null per the kernel's safety contract.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn visit_protocol(
     *         protocol: Handle<SharedProtocol>,
     *         context: NullableCvoid,
     *         visit_versions: VisitVersionsFn,
     *         visit_feature: VisitFeatureFn,
     *     ) {}
     * }
     */
    void visit_protocol(Pointer protocol, Pointer context,
                        VisitVersionsFn visit_versions,
                        VisitFeatureFn visit_feature);

    /** Borrows the snapshot and visits its complete metadata action without engine I/O. */
    void snapshot_visit_metadata(Pointer snapshot, Pointer context, MetadataVisitor visitor);

    /**
     * Visits clustering columns with caller correlation; all inputs and callback values are
     * borrowed. On success, {@code has_value == 0} means not clustered; {@code 1} with
     * {@code out.body == 0} means clustered on no columns. The successful body is the
     * column count; on error it holds an error pointer decoded by KernelErrors.
     */
    void kernel_visit_clustering_columns(Pointer snapshot,
                                      Pointer engine,
                                      Pointer context,
                                      ClusteringColumnFn cb,
        Pointer correlationId, long correlationIdLen,
                                      @Out ExternResulti64 out,
                                      @Out IntByReference has_value);

    /**
     * @return a {@code HandleStringSliceIterator} the caller must release with
     *     {@link #free_string_slice_data(Pointer)}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_partition_columns(
     *         snapshot: Handle<SharedSnapshot>,
     *     ) -> Handle<StringSliceIterator> {}
     * }
     */
    Pointer get_partition_columns(Pointer snapshot);

    /**
     * Drive a string-slice iterator one step. The visitor is invoked exactly once
     * with the next slice when the return is {@code true}; when {@code false} the
     * iterator is exhausted (visitor not called for that step) and must be freed.
     *
     * <p>The visitor's slice argument is split into {@code (Pointer, long)} -- see
     * {@link StringSliceVisitor} for the ABI rationale.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn string_slice_next(
     *         iterator: Handle<StringSliceIterator>,
     *         context: NullableCvoid,
     *         visitor: StringSliceVisitor,
     *     ) -> bool {}
     * }
     */
    // C bool is one byte; reading a wider return can treat undefined upper bits as true.
    byte string_slice_next(Pointer iterator, Pointer context, StringSliceVisitor visitor);

    /**
     * Release a {@code Handle<StringSliceIterator>}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_string_slice_data(iterator: Handle<StringSliceIterator>) {} }
     */
    void free_string_slice_data(Pointer iterator);

    /**
     * Walk a kernel {@code CMetadataMap*} (a per-field {@code FieldMetadata} that
     * preserves each value's Delta type). The visitor is invoked once per entry with
     * the key, a {@code CMetadataValueKind} tag, and the value rendered to a string;
     * the engine uses the tag (see {@link MetadataMapVisitor}) to parse the string back
     * into a typed value rather than inferring the type from the key name.
     *
     * <p>The schema walk uses this to surface per-field metadata (e.g.
     * {@code delta.columnMapping.id}) into the
     * {@link delta.io.unified.internal.ffi.SchemaConstructorAdapter}. The {@code mapPtr}
     * is the {@code metaPtr} passed by {@link SchemaVisitFn#call}; it is valid only
     * for the duration of that visit callback.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn visit_metadata_map(
     *         map: &CMetadataMap,
     *         engine_context: NullableCvoid,
     *         visitor: extern "C" fn(
     *             NullableCvoid, KernelStringSlice, CMetadataValueKind, KernelStringSlice),
     *     ) {}
     * }
     */
    void visit_metadata_map(Pointer mapPtr, Pointer context, MetadataMapVisitor visitor);

    /**
     * @return a {@code HandleSharedSchema} the caller must release with
     *     {@link #free_schema}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn logical_schema(
     *         snapshot: Handle<SharedSnapshot>,
     *     ) -> Handle<SharedSchema> {}
     * }
     */
    Pointer logical_schema(Pointer snapshot);

    /**
     * Release a {@code Handle<SharedSchema>}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_schema(schema: Handle<SharedSchema>) {} }
     */
    void free_schema(Pointer schema);

    /**
     * Walk a schema via a flat-dispatch callback. The kernel takes a
     * fully-populated {@code EngineSchemaVisitor} struct of callbacks and opaque
     * state; the C trampoline in {@code kernel_helpers.c} synthesizes the
     * struct internally and forwards every type-specific call to the flat
     * {@link SchemaVisitFn} dispatch callback.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn visit_schema(
     *         schema: Handle<SharedSchema>,
     *         visitor: *mut EngineSchemaVisitor,
     *     ) -> usize {}
     * }
     *
     * @return id of the top-level field list (a struct that holds the schema's root fields).
     */
    long kernel_visit_schema(Pointer schema, SchemaAllocFn alloc, SchemaVisitFn visit);

    /**
     * @return a {@code Handle<ExclusiveScanBuilder>}. Must be consumed via
     *     {@link #kernel_scan_builder_build} or released via {@link #free_scan_builder}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_builder(
     *         snapshot: Handle<SharedSnapshot>,
     *     ) -> Handle<ExclusiveScanBuilder> {}
     * }
     */
    Pointer scan_builder(Pointer snapshot);

    /**
     * Consume a scan builder to materialize a scan. Consumes the builder
     * regardless of outcome; on success {@code out.body} is the scan handle.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_builder_build(
     *         builder: Handle<ExclusiveScanBuilder>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<SharedScan>> {}
     * }
     */
    void kernel_scan_builder_build(Pointer builder, Pointer engine,
                                @Out ExternResultHandleSharedScan out);

    /** Consumes the scan builder on success and error; borrows the engine and copies the ID. */
    void kernel_scan_builder_with_correlation_id(
            Pointer builder,
            Pointer engine,
            Pointer idPtr,
            long idLen,
            @Out ExternResultHandleExclusiveScanBuilder out);

    /**
     * Replace stats options, consuming the builder on success and error. The C helper builds
     * {@code FfiStatsOptions} from a {@code FfiStatsOptions_Tag} discriminant. The borrowed
     * {@code columns} may be null for an empty array and are read only for the two column-selecting
     * tags. Rust copies all nested paths before returning; errors use the engine's allocator.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_builder_with_stats(
     *         builder: Handle<ExclusiveScanBuilder>,
     *         engine: Handle<SharedExternEngine>,
     *         options: &FfiStatsOptions,
     *     ) -> ExternResult<Handle<ExclusiveScanBuilder>> {}
     * }
     */
    void kernel_scan_builder_with_stats(
        Pointer builder, Pointer engine, int tag, Pointer columns, long columnsLen,
        @Out ExternResultHandleExclusiveScanBuilder out);

    /**
     * Configure what partition values the resulting scan metadata carries. Consumes
     * {@code builder} and returns a fresh handle; the caller must replace its handle and must
     * not reuse or free the old one. Cannot fail, so there is no {@code ExternResult}.
     *
     * <p>{@code options} is the {@code FfiPartitionValuesOptions} discriminant -- pass
     * {@code delta.io.unified.PartitionValuesOptions#ffiCode()}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_builder_with_partition_values(
     *         builder: Handle<ExclusiveScanBuilder>,
     *         options: FfiPartitionValuesOptions,
     *     ) -> Handle<ExclusiveScanBuilder> {}
     * }
     */
    Pointer kernel_scan_builder_with_partition_values(Pointer builder, int options);

    /**
     * Release an unconsumed scan builder.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_scan_builder(builder: Handle<ExclusiveScanBuilder>) {} }
     */
    void free_scan_builder(Pointer builder);

    /**
     * Release a {@code Handle<SharedScan>}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_scan(scan: Handle<SharedScan>) {} }
     */
    void free_scan(Pointer scan);

    /**
     * Resolve the scan's normalized table-root URI. The kernel calls back into
     * the engine via {@code AllocateStringFn} with the URI as a slice; the
     * engine captures the bytes and the kernel returns the engine-allocated
     * pointer (which we discard for this use case).
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_table_root(
     *         scan: Handle<SharedScan>,
     *         allocate_fn: AllocateStringFn,
     *     ) -> NullableCvoid {}
     * }
     */
    Pointer scan_table_root(Pointer scan, AllocateStringFn allocate_fn);

    /**
     * Initialize the scan-metadata iterator.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_metadata_iter_init(
     *         engine: Handle<SharedExternEngine>,
     *         scan: Handle<SharedScan>,
     *     ) -> ExternResult<Handle<SharedScanMetadataIterator>> {}
     * }
     */
    void kernel_scan_metadata_iter_init(Pointer engine, Pointer scan,
                                      @Out ExternResultHandleSharedScanMetadataIterator out);

    /**
     * Pull the next batch from the scan-metadata iterator. On success
     * {@code out.body} is a {@code *mut ScanMetadataArrowResult}; the engine
     * reads inline array/schema/selection_vector by offset, then frees with
     * {@link #free_scan_metadata_arrow_result}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_metadata_next_arrow(
     *         data: Handle<SharedScanMetadataIterator>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<*mut ScanMetadataArrowResult> {}
     * }
     */
    void kernel_scan_metadata_next_arrow(Pointer iter, Pointer engine,
                                       @Out ExternResultArrowResultPtr out);

    /**
     * Build the declarative metadata-scan plan for a scan.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_declarative_metadata_plan(
     *         scan: Handle<SharedScan>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<OptionalValue<KernelOwnedBytes>> {}
     * }
     */
    void kernel_scan_declarative_metadata_plan(Pointer scan, Pointer engine,
                                            @Out ScanPlanResult out);

    /**
     * Free a {@code KernelOwnedBytes} buffer obtained from kernel.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn free_kernel_bytes(bytes: KernelOwnedBytes) {}
     * }
     */
    void kernel_free_kernel_bytes(Pointer ptr, long len);

    /**
     * Release a scan-metadata iterator.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_scan_metadata_iter(data: Handle<SharedScanMetadataIterator>) {} }
     */
    void free_scan_metadata_iter(Pointer iter);

    /**
     * Release a {@code ScanMetadataArrowResult} after Arrow Java has consumed
     * its arrays.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_scan_metadata_arrow_result(result: *mut ScanMetadataArrowResult) {} }
     */
    void free_scan_metadata_arrow_result(Pointer result);

    /**
     * @return a {@code HandleSharedSchema} for the scan's physical schema
     *     (post-pruning, pre-transformation). Must be freed via
     *     {@link #free_schema(Pointer)}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_physical_schema(
     *         scan: Handle<SharedScan>,
     *     ) -> Handle<SharedSchema> {}
     * }
     */
    Pointer scan_physical_schema(Pointer scan);

    /**
     * @return a {@code HandleSharedSchema} for the scan's logical schema.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn scan_logical_schema(
     *         scan: Handle<SharedScan>,
     *     ) -> Handle<SharedSchema> {}
     * }
     */
    Pointer scan_logical_schema(Pointer scan);

    /** Borrows the scan and returns a separately owned Snapshot, released by free_snapshot. */
    Pointer scan_snapshot(Pointer scan);

    // === Write-path symbols ====================================================

    /** Consumes the transaction on either result; borrows the map and engine. */
    void kernel_update_table_txn_with_operation_metrics(
        Pointer transaction, Pointer metrics, Pointer engine,
        @Out ExternResultHandleExclusiveUpdateTableTransaction out);

    /** Consumes the transaction on either result; borrows the map and engine. */
    void kernel_create_table_txn_with_operation_metrics(
        Pointer transaction, Pointer metrics, Pointer engine,
        @Out ExternResultHandleExclusiveCreateTableTransaction out);

    /** Borrows the snapshot, engine info, and engine; returns an owned builder. */
    void kernel_new_update_table_txn_builder(
            Pointer snapshot, int operation, Pointer info, long infoLength, boolean dataChange,
            Pointer engine,
            @Out ExternResultHandleExclusiveUpdateTableTransactionBuilder out);

    /** Borrows the snapshot, operation name, engine info, and engine; returns an owned builder. */
    void kernel_new_update_table_txn_builder_with_custom_operation(
            Pointer snapshot, Pointer operation, long operationLength, Pointer info,
            long infoLength, boolean dataChange, Pointer engine,
            @Out ExternResultHandleExclusiveUpdateTableTransactionBuilder out);

    /** Consumes an update-table builder without building a transaction. */
    void free_update_table_txn_builder(Pointer builder);

    /** Consumes the builder on either result, borrowing the application identifier and engine. */
    void kernel_update_table_txn_builder_with_transaction_id(
            Pointer builder,
            Pointer applicationId,
            long applicationIdLength,
            long version,
            Pointer engine,
            @Out ExternResultHandleExclusiveUpdateTableTransactionBuilder out);

    /** Consumes the builder on either result and borrows the engine. */
    void kernel_update_table_txn_builder_build(
            Pointer builder,
            Pointer engine,
            @Out ExternResultHandleExclusiveUpdateTableTransaction out);

    /** Consumes both builder and committer on either result and borrows the engine. */
    void kernel_update_table_txn_builder_build_with_committer(
            Pointer builder,
            Pointer engine,
            Pointer committer,
            @Out ExternResultHandleExclusiveUpdateTableTransaction out);

    /**
     * Stage a {@code domainMetadata} add on the transaction. Consumes {@code txn} and (on OK)
     * returns a new transaction handle.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_with_domain_metadata(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         domain: KernelStringSlice,
     *         configuration: KernelStringSlice,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {}
     * }
     */
    void kernel_update_table_txn_with_domain_metadata(
            Pointer txn,
            Pointer domain_ptr,
            long domain_len,
            Pointer configuration_ptr,
            long configuration_len,
            Pointer engine,
            @Out ExternResultHandleExclusiveUpdateTableTransaction out);

    /**
     * Stage a {@code domainMetadata} removal tombstone. Consumes {@code txn} and (on OK) returns a
     * new transaction handle.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_with_domain_metadata_removed(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         domain: KernelStringSlice,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {}
     * }
     */
    void kernel_update_table_txn_with_domain_metadata_removed(
            Pointer txn,
            Pointer domain_ptr,
            long domain_len,
            Pointer engine,
            @Out ExternResultHandleExclusiveUpdateTableTransaction out);

    /**
     * Set an explicit row-tracking high-water mark when coordinating row IDs with another system.
     * Consumes {@code txn} and (on OK) returns a new transaction handle.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_with_row_tracking_high_water_mark(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         high_water_mark: i64,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {}
     * }
     */
    void kernel_update_table_txn_with_row_tracking_high_water_mark(
            Pointer txn,
            long highWaterMark,
            Pointer engine,
            @Out ExternResultHandleExclusiveUpdateTableTransaction out);

    /**
     * Visit each top-level logical column that declares a column default. The callback receives
     * borrowed string slices for the column name and raw SQL, so the shim flattens both {@code
     * KernelStringSlice} parameters to {@code (Pointer, long)} pairs. The {@code
     * ExternResult<usize>} return becomes an {@code @Out ExternResultUsize}.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_visit_top_level_column_defaults(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         engine: Handle<SharedExternEngine>,
     *         engine_context: NullableCvoid,
     *         visitor: extern "C" fn(NullableCvoid, KernelStringSlice, KernelStringSlice),
     *     ) -> ExternResult<usize> {}
     * }
     *
     * {@snippet lang=c :
     *     void kernel_update_table_txn_visit_top_level_column_defaults(
     *         void *txn, void *engine, void *kernel_ctx, ColumnDefaultVisitor kernel_cb,
     *         ExternResultusize *out);
     * }
     */
    void kernel_update_table_txn_visit_top_level_column_defaults(
            Pointer txn,
            Pointer engine,
            Pointer context,
            ColumnDefaultVisitor visitor,
            @Out ExternResultUsize out);

    /**
     * Acknowledge that the connector will materialize column defaults before writing. Direct kernel
     * call; does not consume {@code txn}.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_ack_column_defaults(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *     ) {}
     * }
     */
    void update_table_txn_ack_column_defaults(Pointer txn);

    /**
     * Commit the transaction. Consumes {@code txn}; {@code out.body} on OK is a {@code
     * HandleExclusiveCommittedTransaction} which must then be released with {@link
     * #free_committed_transaction}.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_commit(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCommittedTransaction>> {}
     * }
     */
    void kernel_update_table_txn_commit(
            Pointer txn, Pointer engine, @Out ExternResultHandleExclusiveCommittedTransaction out);

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn committed_transaction_version(
     *         txn: &Handle<ExclusiveCommittedTransaction>,
     *     ) -> u64 {}
     * }
     */
    long kernel_committed_transaction_version(Pointer committedTxn);

    /** Borrows the committed transaction and returns an independently owned optional snapshot. */
    void kernel_committed_transaction_post_commit_snapshot(
            Pointer committedTxn, OptionalValueHandleSharedSnapshot result);

    /** Consumes the transaction on success and error; borrows the path, engine, and result. */
    void kernel_update_table_txn_with_root_manifest_file(
            Pointer transaction, Pointer path, long pathLength, long lastModified, long size,
            Pointer engine, ExternResultHandleExclusiveUpdateTableTransaction result);

    /**
     * Release a committed-transaction handle obtained from {@link #kernel_update_table_txn_commit}
     * or {@link #kernel_create_table_txn_commit}.
     *
     * {@snippet
     *  lang=rust : pub unsafe extern "C" fn free_committed_transaction(
     *      txn: Handle<ExclusiveCommittedTransaction>) {}
     * }
     */
    void free_committed_transaction(Pointer committedTxn);

    /**
     * Release a transaction handle that was not committed.
     *
     * {@snippet
     *  lang=rust : pub unsafe extern "C" fn free_update_table_txn(
     *      txn: Handle<ExclusiveUpdateTableTransaction>) {}
     * }
     */
    void free_update_table_txn(Pointer txn);

    // === Unity Catalog committer (delta-kernel-unity-catalog feature) ===========
    /**
     * Register a {@link CCommitFn} as a UC commit client ({@code CCommit} shim).
     * Caller must keep {@code callback} reachable until the committer/transaction is done.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_uc_commit_client(
     *         context: NullableCvoid,
     *         commit_callback: CCommit,
     *     ) -> Handle<SharedFfiUCCommitClient> {}
     * }
     * {@snippet lang=c :
     *     HandleSharedFfiUCCommitClient kernel_get_uc_commit_client(CCommitFn callback);
     * }
     */
    Pointer kernel_get_uc_commit_client(CCommitFn callback);

    /**
     * Release a UC commit-client handle obtained from {@link #kernel_get_uc_commit_client}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_uc_commit_client(commit_client: Handle<SharedFfiUCCommitClient>) {} }
     */
    void free_uc_commit_client(Pointer commitClient);

    /**
     * Build a {@code MutableCommitter} from a commit client + table id. Returns
     * ExternResult by value, so the shim wraps it as an {@code @Out} thunk.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_uc_committer(
     *         commit_client: Handle<SharedFfiUCCommitClient>,
     *         table_id: KernelStringSlice,
     *         catalog: KernelStringSlice,
     *         schema: KernelStringSlice,
     *         table_name: KernelStringSlice,
     *         error_fn: *const ErrorAllocators,
     *     ) -> ExternResult<Handle<MutableCommitter>> {}
     * }
     * {@snippet lang=c :
     *     void kernel_get_uc_committer(HandleSharedFfiUCCommitClient client,
     *                              const char *table_id_ptr, uintptr_t table_id_len,
     *                              const char *catalog_ptr, uintptr_t catalog_len,
     *                              const char *schema_ptr, uintptr_t schema_len,
     *                              const char *table_name_ptr, uintptr_t table_name_len,
     *                              const ErrorAllocators *error_fn,
     *                              ExternResultHandleMutableCommitter *out);
     * }
     */
    void kernel_get_uc_committer(Pointer commitClient,
                             Pointer tableIdPtr, long tableIdLen,
                             Pointer catalogPtr, long catalogLen,
                             Pointer schemaPtr, long schemaLen,
                             Pointer tableNamePtr, long tableNameLen,
                             Pointer error_fn,
                             @Out ExternResultHandleMutableCommitter out);

    /**
     * Release a {@code MutableCommitter} handle. Only needed when the committer is discarded
     * without being consumed by {@link #kernel_update_table_txn_builder_build_with_committer}
     * (which takes ownership).
     *
     * {@snippet
     *  lang=rust : pub unsafe extern "C" fn free_uc_committer(
     *      committer: Handle<MutableCommitter>) {}
     * }
     */
    void free_uc_committer(Pointer committer);

    /**
     * Wrap an Arrow C-data pair into an engine-data handle. The kernel takes
     * {@code FFI_ArrowArray} by value (80-byte struct) which FFI cannot
     * marshal, so the shim moves {@code *array_ptr} into the call and marks
     * the caller's struct released. The kernel consumes the array on success
     * and on error but only borrows the schema: the caller must still invoke
     * the schema's release callback after the call.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_engine_data(
     *         array: FFI_ArrowArray,
     *         schema: *const FFI_ArrowSchema,
     *         allocate_error: *const ErrorAllocators,
     *     ) -> ExternResult<Handle<ExclusiveEngineData>> {}
     * }
     */
    void kernel_get_engine_data(Pointer array_ptr,
                             Pointer schema_ptr,
                             Pointer allocate_error,
                             @Out ExternResultHandleExclusiveEngineData out);

    /**
     * Release an engine-data handle that has not been consumed by the kernel.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_engine_data(data: Handle<ExclusiveEngineData>) {} }
     */
    void free_engine_data(Pointer data);

    /**
     * Stage a batch of file metadata into the transaction. Direct kernel call; consumes {@code
     * write_metadata} unconditionally (even on failure inside the kernel; there is no error return
     * on this entry point).
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_add_files(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         write_metadata: Handle<ExclusiveEngineData>,
     *     ) {}
     * }
     */
    void update_table_txn_add_files(Pointer txn, Pointer write_metadata);

    /**
     * Stage a batch of file removals against the transaction. Consumes {@code data}
     * unconditionally; mutates {@code txn} in place. {@code selection_vector} may be null/empty
     * (treated as "select all rows").
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_remove_files(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         data: Handle<ExclusiveEngineData>,
     *         selection_vector: *const u8,
     *         selection_vector_len: usize,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<bool> {}
     * }
     */
    void kernel_update_table_txn_remove_files(
            Pointer txn,
            Pointer data,
            Pointer selection_vector,
            long selection_vector_len,
            Pointer engine,
            @Out ExternResultBool out);

    // === Deletion-vector updates ===============================================
    // Kernel-side surface: ffi/src/transaction/deletion_vector.rs.

    /**
     * Allocate an empty deletion vector descriptor map. Mirrors the kernel symbol.
     * {@snippet lang=rust :
     *     pub extern "C" fn dv_descriptor_map_new() -> Handle<ExclusiveDvDescriptorMap> {}
     * }
     */
    Pointer dv_descriptor_map_new();

    /**
     * Free an unused deletion vector descriptor map.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn free_dv_descriptor_map(
     *         map: Handle<ExclusiveDvDescriptorMap>,
     *     ) {}
     * }
     */
    void free_dv_descriptor_map(Pointer map);

    /**
     * Free an unused deletion vector descriptor (i.e. one that was not consumed
     * by {@link #kernel_dv_descriptor_map_insert}).
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn free_dv_descriptor(
     *         descriptor: Handle<ExclusiveDvDescriptor>,
     *     ) {}
     * }
     */
    void free_dv_descriptor(Pointer descriptor);

    /**
     * Build a {@code DeletionVectorDescriptor} handle from raw fields. Field validation
     * (storage-type rules, non-negative size/cardinality/offset, etc.) is performed by
     * the kernel's {@code DeletionVectorDescriptor::try_new}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn dv_descriptor_new(
     *         storage_type: c_int,
     *         path_or_inline_dv: KernelStringSlice,
     *         has_offset: bool,
     *         offset: i32,
     *         size_in_bytes: i32,
     *         cardinality: i64,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveDvDescriptor>> {}
     * }
     */
    void kernel_dv_descriptor_new(int storage_type,
                                Pointer path_ptr, long path_len,
                                boolean has_offset,
                                int offset,
                                int size_in_bytes,
                                long cardinality,
                                Pointer engine,
                                @Out ExternResultHandleExclusiveDvDescriptor out);

    /**
     * Insert a descriptor into the map under {@code data_file_path}. Consumes the descriptor
     * before performing fallible work; the kernel owns and releases it on both success and error.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn dv_descriptor_map_insert(
     *         map: Handle<ExclusiveDvDescriptorMap>,
     *         data_file_path: KernelStringSlice,
     *         descriptor: Handle<ExclusiveDvDescriptor>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<bool> {}
     * }
     */
    void kernel_dv_descriptor_map_insert(Pointer map,
                                      Pointer path_ptr, long path_len,
                                      Pointer descriptor,
                                      Pointer engine,
                                      @Out ExternResultBool out);

    /**
     * Stage deletion-vector update actions on the transaction. The kernel consumes {@code dv_map}
     * and {@code scan_iter} unconditionally (both on OK and ERR); the transaction handle is mutated
     * in place and remains live.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn update_table_txn_update_deletion_vectors(
     *         txn: Handle<ExclusiveUpdateTableTransaction>,
     *         dv_map: Handle<ExclusiveDvDescriptorMap>,
     *         scan_iter: Handle<SharedScanMetadataIterator>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<bool> {}
     * }
     */
    void kernel_update_table_txn_update_deletion_vectors(
            Pointer txn,
            Pointer dv_map,
            Pointer scan_iter,
            Pointer engine,
            @Out ExternResultBool out);

    // === Schema / predicate pushdown ===========================================

    /**
     * Shim wrapping {@code scan_builder_with_predicate}. Consumes
     * {@code builder}; on OK returns a fresh {@code HandleExclusiveScanBuilder}.
     * The shim packs {@code visitor} + {@code engine_data} into the
     * {@code EnginePredicate} struct on the C side so FFI does not need a
     * function-pointer Struct field.
     */
    void kernel_scan_builder_with_predicate(Pointer builder, Pointer engine,
                                         PredicatePushVisitorFn visitor,
                                         Pointer engine_data,
                                         @Out ExternResultHandleExclusiveScanBuilder out);

    /** Schema counterpart of {@link #kernel_scan_builder_with_predicate}. */
    void kernel_scan_builder_with_schema(Pointer builder, Pointer engine,
                                      SchemaPushVisitorFn visitor,
                                      Pointer engine_data,
                                      @Out ExternResultHandleExclusiveScanBuilder out);

    // === CREATE TABLE downcalls (engine -> kernel) ============================
    //
    // The kernel calls back into Java through SchemaPushVisitorFn to
    // enumerate schema fields, mirroring kernel_scan_builder_with_schema. Every builder
    // mutation and build consume the input handle, including on error. Successful mutations
    // return a fresh builder handle. create_table_txn_with_domain_metadata /
    // create_table_txn_commit
    // follow the same consume-on-call shape for the transaction handle.

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn new_create_table_txn_builder(
     *         path: KernelStringSlice,
     *         schema: &EngineSchema,
     *         engine_info: KernelStringSlice,
     *         data_change: bool,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {}
     * }
     */
    void kernel_new_create_table_txn_builder(
            Pointer path_ptr,
            long path_len,
            SchemaPushVisitorFn visitor,
            Pointer schema_data,
            Pointer engine_info_ptr,
            long engine_info_len,
            boolean dataChange,
            Pointer engine,
            @Out ExternResultHandleExclusiveCreateTableTransactionBuilder out);

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn create_table_txn_builder_with_table_property(
     *         builder: Handle<ExclusiveCreateTableTransactionBuilder>,
     *         key: KernelStringSlice,
     *         value: KernelStringSlice,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {}
     * }
     */
    void kernel_create_table_txn_builder_with_table_property(
            Pointer builder,
            Pointer key_ptr,
            long key_len,
            Pointer value_ptr,
            long value_len,
            Pointer engine,
            @Out ExternResultHandleExclusiveCreateTableTransactionBuilder out);

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn create_table_txn_builder_with_partition_columns(
     *         builder: Handle<ExclusiveCreateTableTransactionBuilder>,
     *         columns: *const KernelStringSlice,
     *         num_columns: usize,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {}
     * }
     * Consumes the builder on success and error; borrows the column slices and engine.
     */
    void kernel_create_table_txn_builder_with_partition_columns(
            Pointer builder,
            Pointer columns,
            long numColumns,
            Pointer engine,
            @Out ExternResultHandleExclusiveCreateTableTransactionBuilder out);

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn create_table_txn_builder_with_clustering_columns(
     *         builder: Handle<ExclusiveCreateTableTransactionBuilder>,
     *         columns: FfiColumnNameArray,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {}
     * }
     * Consumes the builder on success and error; borrows the column slices and engine.
     */
    void kernel_create_table_txn_builder_with_clustering_columns(
            Pointer builder,
            Pointer columns,
            long numColumns,
            Pointer engine,
            @Out ExternResultHandleExclusiveCreateTableTransactionBuilder out);

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn create_table_txn_builder_build(
     *         builder: Handle<ExclusiveCreateTableTransactionBuilder>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {}
     * }
     */
    void kernel_create_table_txn_builder_build(
            Pointer builder,
            Pointer engine,
            @Out ExternResultHandleExclusiveCreateTableTransaction out);

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn create_table_txn_builder_build_with_committer(
     *         builder: Handle<ExclusiveCreateTableTransactionBuilder>,
     *         engine: Handle<SharedExternEngine>,
     *         committer: Handle<MutableCommitter>,
     *     ) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {}
     * }
     */
    void kernel_create_table_txn_builder_build_with_committer(
            Pointer builder,
            Pointer engine,
            Pointer committer,
            @Out ExternResultHandleExclusiveCreateTableTransaction out);

    /**
     * Add user-controlled domain metadata to a CREATE TABLE transaction. Consumes {@code txn} and
     * (on OK) returns a new transaction handle.
     *
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn create_table_txn_with_domain_metadata(
     *         txn: Handle<ExclusiveCreateTableTransaction>,
     *         domain: KernelStringSlice,
     *         configuration: KernelStringSlice,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {}
     * }
     */
    void kernel_create_table_txn_with_domain_metadata(
            Pointer txn,
            Pointer domain_ptr,
            long domain_len,
            Pointer configuration_ptr,
            long configuration_len,
            Pointer engine,
            @Out ExternResultHandleExclusiveCreateTableTransaction out);

    /**
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn create_table_txn_commit(
     *         txn: Handle<ExclusiveCreateTableTransaction>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCommittedTransaction>> {}
     * }
     */
    void kernel_create_table_txn_commit(
            Pointer txn, Pointer engine, @Out ExternResultHandleExclusiveCommittedTransaction out);

    /**
     * {@snippet
     *  lang=rust : pub unsafe extern "C" fn free_create_table_txn(
     *      txn: Handle<ExclusiveCreateTableTransaction>) {}
     * }
     */
    void free_create_table_txn(Pointer txn);

    /**
     * {@snippet
     *  lang=rust : pub unsafe extern "C" fn free_create_table_txn_builder(
     *      builder: Handle<ExclusiveCreateTableTransactionBuilder>) {}
     * }
     */
    void free_create_table_txn_builder(Pointer builder);

    // === Schema visit_field_* downcalls (engine -> kernel) ====================
    //
    // Primitive variants share one trampoline (kind dispatch); decimal /
    // geometry / geography / struct / array / map / variant get one shim each.
    // Wraps the ExternResult-by-value return into out-param form.

    void kernel_visit_metadata_value(Pointer state, Pointer key_ptr, long key_len,
                                  int kind, Pointer value_ptr, long value_len,
                                  Pointer alloc_err, @Out ExternResultBool out);

    void kernel_visit_field_primitive(Pointer state, int kind,
                                   Pointer name_ptr, long name_len,
                                   boolean nullable,
                                   MetadataPushVisitorFn metadata_visitor,
                                   Pointer metadata_context,
                                   Pointer alloc_err,
                                   @Out ExternResultUsize out);

    void kernel_visit_field_decimal(Pointer state,
                                 Pointer name_ptr, long name_len,
                                 byte precision, byte scale,
                                 boolean nullable,
                                 MetadataPushVisitorFn metadata_visitor,
                                 Pointer metadata_context,
                                 Pointer alloc_err,
                                 @Out ExternResultUsize out);

    void kernel_visit_field_geometry(Pointer state,
                                  Pointer name_ptr, long name_len,
                                  Pointer crs_ptr, long crs_len,
                                  boolean nullable,
                                  MetadataPushVisitorFn metadata_visitor,
                                  Pointer metadata_context,
                                  Pointer alloc_err,
                                  @Out ExternResultUsize out);

    void kernel_visit_field_geography(Pointer state,
                                   Pointer name_ptr, long name_len,
                                   Pointer crs_ptr, long crs_len,
                                   Pointer algorithm_ptr, long algorithm_len,
                                   boolean nullable,
                                   MetadataPushVisitorFn metadata_visitor,
                                   Pointer metadata_context,
                                   Pointer alloc_err,
                                   @Out ExternResultUsize out);

    void kernel_visit_field_struct(Pointer state,
                                Pointer name_ptr, long name_len,
                                Pointer field_ids, long field_count,
                                boolean nullable,
                                MetadataPushVisitorFn metadata_visitor,
                                Pointer metadata_context,
                                Pointer alloc_err,
                                @Out ExternResultUsize out);

    void kernel_visit_field_array(Pointer state,
                               Pointer name_ptr, long name_len,
                               long element_type_id,
                               boolean nullable,
                               MetadataPushVisitorFn metadata_visitor,
                               Pointer metadata_context,
                               Pointer alloc_err,
                               @Out ExternResultUsize out);

    void kernel_visit_field_map(Pointer state,
                             Pointer name_ptr, long name_len,
                             long key_type_id, long value_type_id,
                             boolean nullable,
                             MetadataPushVisitorFn metadata_visitor,
                             Pointer metadata_context,
                             Pointer alloc_err,
                             @Out ExternResultUsize out);

    void kernel_visit_field_variant(Pointer state,
                                 Pointer name_ptr, long name_len,
                                 long variant_struct_id,
                                 boolean nullable,
                                 MetadataPushVisitorFn metadata_visitor,
                                 Pointer metadata_context,
                                 Pointer alloc_err,
                                 @Out ExternResultUsize out);

    // === Expression visit_expression_* / visit_predicate_* downcalls =========
    //
    // Predicate-side and most literal-side visitors return uintptr_t directly
    // (no error path) -- those go through direct kernel symbol calls without a
    // shim. Only the four with ExternResult returns (column / literal_string /
    // literal_decimal / literal_null) need shims.

    void kernel_visit_expression_column(Pointer state,
                                     Pointer parts, long parts_len,
                                     Pointer alloc_err,
                                     @Out ExternResultUsize out);

    void kernel_visit_expression_literal_string(Pointer state,
                                             Pointer value_ptr, long value_len,
                                             Pointer alloc_err,
                                             @Out ExternResultUsize out);

    void kernel_visit_expression_literal_decimal(Pointer state,
                                              long value_hi, long value_lo,
                                              byte precision, byte scale,
                                              Pointer alloc_err,
                                              @Out ExternResultUsize out);

    void kernel_visit_expression_literal_null(Pointer state,
                                           byte type_tag, byte precision, byte scale,
                                           Pointer alloc_err,
                                           @Out ExternResultUsize out);

    // Direct kernel symbols (no ExternResult, no shim needed).
    long visit_expression_literal_int  (Pointer state, int value);
    long visit_expression_literal_long (Pointer state, long value);
    long visit_expression_literal_short(Pointer state, short value);
    long visit_expression_literal_byte (Pointer state, byte value);
    long visit_expression_literal_float (Pointer state, float value);
    long visit_expression_literal_double(Pointer state, double value);
    long visit_expression_literal_bool  (Pointer state, boolean value);
    long visit_expression_literal_date     (Pointer state, int value);
    long visit_expression_literal_timestamp(Pointer state, long value);
    long visit_expression_literal_timestamp_ntz(Pointer state, long value);
    long visit_expression_literal_binary(Pointer state, Pointer value, long len);

    long visit_predicate_eq      (Pointer state, long a, long b);
    long visit_predicate_ne      (Pointer state, long a, long b);
    long visit_predicate_lt      (Pointer state, long a, long b);
    long visit_predicate_le      (Pointer state, long a, long b);
    long visit_predicate_gt      (Pointer state, long a, long b);
    long visit_predicate_ge      (Pointer state, long a, long b);
    long visit_predicate_distinct(Pointer state, long a, long b);
    long visit_predicate_in      (Pointer state, long a, long b);
    /** Shim that wraps a (ids, count) Java array as an EngineIterator before
     *  calling the kernel-direct {@code visit_predicate_and}/{@code _or}, which
     *  take a struct-by-pointer with a function-pointer field that FFI cannot
     *  construct directly. */
    long kernel_visit_predicate_and (Pointer state, Pointer ids, long count);
    long kernel_visit_predicate_or  (Pointer state, Pointer ids, long count);
    long visit_predicate_not     (Pointer state, long inner_pred);
    long visit_predicate_is_null (Pointer state, long inner_expr);

    // === Declarative plan execution (PlanExecutor) ===========================

    /**
     * Build a {@code PlanExecutor} backed by an engine {@code execute_op} callback.
     * {@code capabilities} must be a valid {@link FfiPlanExecutorCapabilities} discriminant.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_plan_executor(
     *         context: NullableCvoid,
     *         callback: CExecuteOpFn,
     *         capabilities: FfiPlanExecutorCapabilities,
     *     ) -> Handle<SharedPlanExecutor> {}
     * }
     */
    Pointer get_plan_executor(Pointer context, CExecuteOpFn callback, int capabilities);

    /**
     * Free a plan executor obtained from {@link #get_plan_executor}. Only needed when the executor
     * is discarded without being consumed by {@link #kernel_get_plan_based_engine}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn free_plan_executor(executor: Handle<SharedPlanExecutor>) {}
     * }
     */
    void free_plan_executor(Pointer executor);

    /**
     * Consume a {@code SharedPlanExecutor} handle and return a {@code PlanBasedEngine} as a
     * {@code Handle<SharedExternEngine>} (freed via {@link #free_engine}), optionally delegating
     * operations the plan-execution path does not implement to a fallback engine.
     *
     * <p>The {@code kernel_} shim rebuilds the fallback from a flat {@code (has_fallback, fallback)}
     * pair. Pass {@code has_fallback = 1} with a borrowed fallback handle to delegate unimplemented
     * plan-path operations to it, or {@code has_fallback = 0} (and a null {@code fallback}) to have
     * them return an unsupported error instead. The no-fallback case is required for a table path
     * only the caller's filesystem can resolve: building a fallback resolves the path itself and
     * rejects a scheme the kernel's object store does not know.
     *
     * <p>The {@code plan_executor} handle is consumed. When present, the {@code fallback} handle is
     * only borrowed: the caller retains ownership and must free it separately via
     * {@link #free_engine}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_plan_based_engine(
     *         plan_executor: Handle<SharedPlanExecutor>,
     *         fallback_engine: OptionalValue<Handle<SharedExternEngine>>,
     *         allocate_error: *const ErrorAllocators,
     *     ) -> Handle<SharedExternEngine> {}
     * }
     * {@snippet lang=c :
     *     void *kernel_get_plan_based_engine(void *plan_executor, int32_t has_fallback,
     *                                     void *fallback, const ErrorAllocators *allocate_error);
     * }
     */
    Pointer kernel_get_plan_based_engine(
        Pointer plan_executor, int has_fallback, Pointer fallback, Pointer allocate_error);

    /**
     * Populate an {@code execute_op} {@code out} pointer with {@code Success(CPlanResult::Unit)} --
     * the plan produced no value (e.g. a write/commit).
     * {@snippet lang=c :
     *     void kernel_EngineExecResultCPlanResult_set_success_unit(EngineExecResult_CPlanResult *out);
     * }
     */
    void kernel_EngineExecResultCPlanResult_set_success_unit(Pointer out);

    /**
     * Populate an {@code execute_op} {@code out} pointer with
     * {@code Success(CPlanResult::Data(CEngineDataIterator{state, next, free}))}.
     *
     * {@snippet lang=c :
     *     void kernel_EngineExecResultCPlanResult_set_success_data(EngineExecResult_CPlanResult *out,
     *                                                           void *state,
     *                                                           CIterNextFn next, CIterFreeFn free);
     * }
     */
    void kernel_EngineExecResultCPlanResult_set_success_data(Pointer out, Pointer state,
                                                          CIterNextFn next, CIterFreeFn free);

    /**
     * Populate an {@code execute_op} {@code out} pointer with
     * {@code Success(CPlanResult::FileMeta(CFileMetaIterator{state, next, free}))}.
     */
    void kernel_EngineExecResultCPlanResult_set_success_file_meta(Pointer out, Pointer state,
                                                               CIterNextFn next, CIterFreeFn free);

    /**
     * Populate an {@code execute_op} {@code out} pointer with
     * {@code Success(CPlanResult::Bytes(CBytesIterator{state, next, free}))}.
     */
    void kernel_EngineExecResultCPlanResult_set_success_bytes(Pointer out, Pointer state,
                                                           CIterNextFn next, CIterFreeFn free);

    /**
     * Populate an {@code execute_op} {@code out} pointer with
     * {@code Success(CPlanResult::ParquetFooter(CParquetFooter{schema_proto}))}, where
     * {@code schema_proto} is a {@code Handle<ExclusiveRustBytes>} (from
     * {@link #kernel_allocate_kernel_bytes}) carrying the proto-serialized schema. Kernel
     * consumes and frees the handle when it decodes the footer.
     * {@snippet lang=c :
     *     void kernel_EngineExecResultCPlanResult_set_success_parquet_footer(
     *         EngineExecResult_CPlanResult *out, void *schema_proto);
     * }
     */
    void kernel_EngineExecResultCPlanResult_set_success_parquet_footer(Pointer out,
                                                                    Pointer schemaProto);

    /**
     * Populate an {@code execute_op} {@code out} pointer with
     * {@code Failure(EngineExecError{etype, message})}.
     */
    void kernel_EngineExecResultCPlanResult_set_failure(Pointer out, int etype, Pointer msgHandle);

    /**
     * Populate a Data iterator {@code next} {@code out} pointer with {@code None} (iteration done).
     */
    void kernel_OptionalValueEngineExecResultHandle_set_none(Pointer out);

    /**
     * Populate a Data iterator {@code next} {@code out} pointer with {@code Some(Success(handle))},
     * yielding one {@code Handle<ExclusiveEngineData>}.
     */
    void kernel_OptionalValueEngineExecResultHandle_set_some_engine_data(Pointer out, Pointer handle);

    /**
     * Populate a Data iterator {@code next} {@code out} pointer with
     * {@code Some(Failure(EngineExecError{etype, message}))}.
     */
    void kernel_OptionalValueEngineExecResultHandle_set_failure(Pointer out, int etype,
                                                             Pointer msgHandle);

    /**
     * Populate a FileMeta/Bytes iterator {@code next} {@code out} pointer with {@code None}
     * (iteration done).
     */
    void kernel_OptionalValueEngineExecResultArrowArray_set_none(Pointer out);

    /**
     * Populate a FileMeta/Bytes iterator {@code next} {@code out} pointer with
     * {@code Some(Success(array))}, yielding one item as an {@code FFI_ArrowArray}.
     */
    void kernel_OptionalValueEngineExecResultArrowArray_set_some_array(Pointer out, Pointer arrayPtr);

    /**
     * Populate a FileMeta/Bytes iterator {@code next} {@code out} pointer with
     * {@code Some(Failure(EngineExecError{etype, message}))}.
     */
    void kernel_OptionalValueEngineExecResultArrowArray_set_failure(Pointer out, int etype,
                                                                 Pointer msgHandle);

    // === Opaque-predicate construction ===========================================
    //
    // visit_predicate_opaque{,_with_eval} return ExternResult<usize>, so they are
    // wrapped by kernel_helpers.c shims using the standard @Out ExternResultUsize
    // pattern. _with_eval takes the COpaqueEvalCallbacks struct by value at visit
    // time (no kernel context handle); the shim builds the struct native-side from
    // the three callbacks below.

    /**
     * Build {@code Predicate::Opaque(name, ids...)} with no eval callback. Kernel
     * keeps every file and row when this predicate participates in pruning.
     * Wrapper passes children as a flat {@code uintptr_t[]} (FFI can't model the
     * kernel's {@code EngineIterator} callback struct directly).
     */
    void kernel_visit_predicate_opaque(Pointer state,
                                    Pointer name_ptr, long name_len,
                                    Pointer ids, long count,
                                    Pointer alloc_err,
                                    @Out ExternResultUsize out);

    /**
     * Build an opaque predicate carrying the engine eval callbacks. The shim packs a
     * fresh {@code EvalCtx} (the kernel's {@code engine_state}) plus the C
     * trampolines into a {@code COpaqueEvalCallbacks} struct and passes it by value to
     * the kernel, which owns {@code engine_state} and invokes {@code free_state} once
     * when the predicate (and its data-skipping clones) drop. The callback objects
     * must stay reachable until then.
     */
    void kernel_visit_predicate_opaque_with_eval(Pointer state,
                                              Pointer name_ptr, long name_len,
                                              Pointer ids, long count,
                                              OpaqueEvalPredicateCallback eval_pred_rows,
                                              OpaqueEvalPredicateCallback eval_pred_stats,
                                              OpaqueFreeStateCallback free_state,
                                              Pointer alloc_err,
                                              @Out ExternResultUsize out);

    // === CommitRange ========================================================
    //
    // The commit-range FFI builds a CommitRange from a table path + start
    // version, then iterates per-commit CommitActions, each of which exposes a
    // FileReadResultIterator over the commit's projected action batches.
    //
    // ExternResult-by-value returns route through a {@code kernel_} thunk + an
    // {@code @Out} struct argument (see the class doc); void/plain returns bind
    // the kernel symbol directly. The action-kind array is a C array of
    // {@code KernelDeltaAction} (a 4-byte C enum), passed as a (Pointer, len)
    // pair over an int32 buffer the Java side fills in.

    /**
     * Allocate a commit-range builder for {@code path} starting at
     * {@code start_version}, against an existing engine.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn commit_range_builder_for(
     *         path: KernelStringSlice,
     *         start_version: Version,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveCommitRangeBuilder>> {}
     * }
     */
    void kernel_commit_range_builder_for(Pointer path_ptr, long path_len, long start_version,
                                      Pointer engine,
                                      @Out ExternResultHandleMutableFfiCommitRangeBuilder out);

    /**
     * Pin the end version of the range. The call consumes the input builder and directly returns
     * its replacement, so no result thunk is needed.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn commit_range_builder_with_end_version(
     *         builder: Handle<ExclusiveCommitRangeBuilder>,
     *         end_version: Version,
     *     ) -> Handle<ExclusiveCommitRangeBuilder> {}
     * }
     */
    Pointer commit_range_builder_with_end_version(Pointer builder, long end_version);

    /** Set the catalog-ratified staged-commit tail on the builder. */
    void kernel_commit_range_builder_set_log_tail(Pointer builder,
                                               Pointer paths_ptr,
                                               long paths_len,
                                               long max_catalog_version,
                                               @Out
                                               ExternResultHandleMutableFfiCommitRangeBuilder out);

    /** Set the maximum version ratified by the catalog. */
    Pointer commit_range_builder_with_max_catalog_version(
        Pointer builder, long max_catalog_version);

    /** Configure build-time commit-range validation. Consumes and replaces {@code builder}. */
    Pointer commit_range_builder_with_commit_range_validation(
        Pointer builder, boolean commit_range_validation);

    /** Configure lazy gap handling. Consumes and replaces {@code builder}. */
    Pointer commit_range_builder_with_fail_on_data_loss(
        Pointer builder, boolean fail_on_data_loss);

    /**
     * Consume the builder and produce a {@code CommitRange}. The builder is
     * always freed by this call (success or failure).
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn commit_range_builder_build(
     *         builder: Handle<ExclusiveCommitRangeBuilder>,
     *     ) -> ExternResult<Handle<SharedCommitRange>> {}
     * }
     */
    void kernel_commit_range_builder_build(Pointer builder,
                                        @Out ExternResultHandleSharedCommitRange out);

    /**
     * Free a commit-range builder without building (e.g. on an error path).
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn free_commit_range_builder(
     *         builder: Handle<ExclusiveCommitRangeBuilder>,
     *     ) {}
     * }
     */
    void free_commit_range_builder(Pointer builder);

    /**
     * Free a {@code CommitRange}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_commit_range(commit_range: Handle<SharedCommitRange>) {} }
     */
    void free_commit_range(Pointer commit_range);

    /**
     * The commit version of this commit action. Plain return -> direct symbol.
     * {@snippet lang=rust : pub unsafe extern "C" fn commit_action_version(commit_action: Handle<SharedCommitAction>) -> u64 {} }
     */
    long commit_action_version(Pointer commit_action);

    /**
     * The commit timestamp (millis since epoch). Plain return -> direct symbol.
     * {@snippet lang=rust : pub unsafe extern "C" fn commit_action_timestamp(commit_action: Handle<SharedCommitAction>) -> i64 {} }
     */
    long commit_action_timestamp(Pointer commit_action);

    /**
     * Get an iterator over this commit's projected action batches. Drain it with
     * {@link #kernel_read_result_next} and release it with {@link #free_read_result_iter}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn commit_action_get_actions(
     *         commit_action: Handle<SharedCommitAction>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<Handle<ExclusiveFileReadResultIterator>> {}
     * }
     */
    void kernel_commit_action_get_actions(Pointer commit_action, Pointer engine,
                                       @Out ExternResultHandleExclusiveFileReadResultIterator out);

    /**
     * Free a {@code CommitAction}.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_commit_action(commit_action: Handle<SharedCommitAction>) {} }
     */
    void free_commit_action(Pointer commit_action);

    /**
     * Get an iterator over the commits in {@code commit_range}, projecting the
     * given action kinds into each commit's read schema. {@code actions_ptr}
     * points to {@code actions_len} contiguous {@code KernelDeltaAction} (int32)
     * values. Errors if {@code actions} is empty or contains duplicates.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn commit_range_commits(
     *         commit_range: Handle<SharedCommitRange>,
     *         engine: Handle<SharedExternEngine>,
     *         actions: *const KernelDeltaAction,
     *         actions_len: usize,
     *     ) -> ExternResult<Handle<SharedCommitActionsIterator>> {}
     * }
     */
    void kernel_commit_range_commits(Pointer commit_range, Pointer engine,
                                  Pointer actions_ptr, long actions_len,
                                  @Out ExternResultHandleSharedCommitActionsIterator out);

    /**
     * Like {@link #kernel_commit_range_commits}, but seeds protocol/metadata
     * validation from {@code start_snapshot}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn commit_range_commits_with_snapshot(
     *         commit_range: Handle<SharedCommitRange>,
     *         engine: Handle<SharedExternEngine>,
     *         start_snapshot: Handle<SharedSnapshot>,
     *         actions: *const KernelDeltaAction,
     *         actions_len: usize,
     *     ) -> ExternResult<Handle<SharedCommitActionsIterator>> {}
     * }
     */
    void kernel_commit_range_commits_with_snapshot(Pointer commit_range, Pointer engine,
                                                Pointer start_snapshot,
                                                Pointer actions_ptr, long actions_len,
                                                @Out ExternResultHandleSharedCommitActionsIterator out);

    /**
     * Advance the commit-actions iterator. On a successful, non-exhausted call
     * the kernel invokes {@code visitor} once with an owned
     * {@code SharedCommitAction} handle (free via {@link #free_commit_action}),
     * and {@code out.body} is {@code true}; {@code false} signals exhaustion.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn commit_range_commits_next(
     *         data: Handle<SharedCommitActionsIterator>,
     *         engine_context: NullableCvoid,
     *         engine_visitor: extern "C" fn(NullableCvoid, Handle<SharedCommitAction>),
     *     ) -> ExternResult<bool> {}
     * }
     */
    void kernel_commit_range_commits_next(Pointer iter, Pointer context,
                                       CommitActionVisitor visitor,
                                       @Out ExternResultBool out);

    /**
     * Free a commit-actions iterator.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_commit_actions_iter(data: Handle<SharedCommitActionsIterator>) {} }
     */
    void free_commit_actions_iter(Pointer iter);

    /** Consume the builder on success or error and return an owned iterator on success. */
    void kernel_commit_range_builder_into_commit_files(
        Pointer builder,
        @Out ExternResultHandleSharedCommitFilesIterator out);

    /** Advance the commit-file iterator with a callback-scoped borrowed record. */
    void kernel_commit_range_commit_files_next(
        Pointer iter,
        Pointer context,
        CommitFileVisitor visitor,
        @Out ExternResultBool out);

    /** Release an owned commit-file iterator. */
    void free_commit_files_iter(Pointer iter);

    // === FileReadResultIterator drain (generic) =============================
    //
    // commit_action_get_actions hands back a FileReadResultIterator yielding
    // ExclusiveEngineData batches. These are the kernel's existing engine_funcs
    // read-result primitives, used here to drain commit-action batches to Arrow.

    /**
     * Advance the file-read-result iterator. On a successful, non-exhausted call
     * the kernel invokes {@code visitor} once with an owned
     * {@code ExclusiveEngineData} handle (consume via {@link #kernel_get_raw_arrow_data}
     * or free via {@code free_engine_data}), and {@code out.body} is {@code true};
     * {@code false} signals exhaustion.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn read_result_next(
     *         data: Handle<ExclusiveFileReadResultIterator>,
     *         engine_context: NullableCvoid,
     *         engine_visitor: extern "C" fn(NullableCvoid, Handle<ExclusiveEngineData>),
     *     ) -> ExternResult<bool> {}
     * }
     */
    void kernel_read_result_next(Pointer iter, Pointer context,
                              EngineDataVisitor visitor,
                              @Out ExternResultBool out);

    /**
     * Free a file-read-result iterator.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_read_result_iter(data: Handle<ExclusiveFileReadResultIterator>) {} }
     */
    void free_read_result_iter(Pointer iter);

    /**
     * Convert an {@code ExclusiveEngineData} batch (consumed) into an Arrow
     * C-data pair. On success {@code out.body} is a {@code *mut ArrowFFIData}
     * (inline FFI_ArrowArray at +0, FFI_ArrowSchema at +80); the engine imports
     * it via the Arrow C Data Interface and frees the container with
     * {@link #free_arrow_ffi_data}.
     * {@snippet lang=rust :
     *     pub unsafe extern "C" fn get_raw_arrow_data(
     *         data: Handle<ExclusiveEngineData>,
     *         engine: Handle<SharedExternEngine>,
     *     ) -> ExternResult<*mut ArrowFFIData> {}
     * }
     */
    void kernel_get_raw_arrow_data(Pointer engine_data, Pointer engine,
                                @Out ExternResultArrowFFIData out);

    /**
     * Free an {@code ArrowFFIData} container produced by {@link #kernel_get_raw_arrow_data}.
     * Safe to call after the inner array/schema have been move-imported.
     * {@snippet lang=rust : pub unsafe extern "C" fn free_arrow_ffi_data(data: *mut ArrowFFIData) {} }
     */
    void free_arrow_ffi_data(Pointer arrow_ffi_data);

    /** Install process-wide semantic callbacks for metric events decoded by the FFI C shim. */
    boolean kernel_enable_metrics_reporting(
            MetricCallbacks.LogSegmentLoadSuccess logSegmentLoadSuccess,
            MetricCallbacks.LogSegmentLoadFailure logSegmentLoadFailure,
            MetricCallbacks.ProtocolMetadataLoadSuccess protocolMetadataLoadSuccess,
            MetricCallbacks.ProtocolMetadataLoadFailure protocolMetadataLoadFailure,
            MetricCallbacks.SnapshotBuildSuccess snapshotBuildSuccess,
            MetricCallbacks.SnapshotBuildFailure snapshotBuildFailure,
            MetricCallbacks.TransactionCommitSuccess transactionCommitSuccess,
            MetricCallbacks.TransactionCommitFailure transactionCommitFailure,
            MetricCallbacks.DomainMetadataLoadSuccess domainMetadataLoadSuccess,
            MetricCallbacks.DomainMetadataLoadFailure domainMetadataLoadFailure,
            MetricCallbacks.SetTransactionLoadSuccess setTransactionLoadSuccess,
            MetricCallbacks.SetTransactionLoadFailure setTransactionLoadFailure,
            MetricCallbacks.CrcReadSuccess crcReadSuccess,
            MetricCallbacks.CrcReadFailure crcReadFailure,
            MetricCallbacks.JsonReadCompleted jsonReadCompleted,
            MetricCallbacks.ParquetReadCompleted parquetReadCompleted,
            MetricCallbacks.ScanMetadataCompleted scanMetadataCompleted,
            MetricCallbacks.StorageListCompleted storageListCompleted,
            MetricCallbacks.StorageReadCompleted storageReadCompleted,
            MetricCallbacks.StorageCopyCompleted storageCopyCompleted,
            MetricCallbacks.CheckpointWriteSuccess checkpointWriteSuccess,
            MetricCallbacks.CheckpointWriteFailure checkpointWriteFailure,
            MetricCallbacks.ChecksumWriteSuccess checksumWriteSuccess,
            MetricCallbacks.ChecksumWriteFailure checksumWriteFailure,
            MetricCallbacks.LastCheckpointReadCompleted lastCheckpointReadCompleted,
            MetricCallbacks.ScanPlanGenerationCompleted scanPlanGenerationCompleted);

    /** Borrows the snapshot and engine; callback fields expire on return. */
    void kernel_snapshot_checkpoint_info(Pointer snapshot, Pointer engine, Pointer context,
            CheckpointInfoVisitor visitor, ExternResultBool out);

    // === Native-heap accounting (PROCESS-GLOBAL) ==============================
    //
    // Counters maintained by the kernel's tracking global allocator (the FFI
    // crate's `alloc-tracking` feature). They are PROCESS-WIDE, not per-engine
    // or per-operation: the kernel library is dlopen'd once per JVM, so a single
    // set of Rust statics backs every handle. All four are plain-scalar returns
    // (bool / u64) with no ExternResult, so they bind the kernel symbol directly
    // with no kernel_helpers.c shim.
    //
    // These getters exist unconditionally in the kernel ABI; they return 0 /
    // false when the loaded library was built without `alloc-tracking`. Probe
    // {@link #alloc_tracking_enabled} before trusting the byte counts.

    /**
     * Whether the loaded kernel library was compiled with the tracking global
     * allocator installed. When {@code false}, the {@code *_native_bytes}
     * getters return 0 and carry no signal.
     * {@snippet lang=rust :
     *     pub extern "C" fn alloc_tracking_enabled() -> bool {}
     * }
     */
    boolean alloc_tracking_enabled();

    /**
     * Peak native bytes ever simultaneously live since the library was loaded
     * (or the last {@link #reset_peak_native_bytes}). PROCESS-WIDE high-water
     * mark -- not scoped to any engine, snapshot, or scan. Counts Rust
     * {@code Layout::size} only (excludes C/{@code mmap} allocations and
     * allocator overhead), so it is a lower bound on process RSS. Returns 0 if
     * the library was built without {@code alloc-tracking}.
     * {@snippet lang=rust :
     *     pub extern "C" fn peak_native_bytes() -> u64 {}
     * }
     */
    long peak_native_bytes();

    /**
     * Native bytes currently live (allocated but not yet freed). PROCESS-WIDE.
     * Counts Rust {@code Layout::size} only. Returns 0 if the library was built
     * without {@code alloc-tracking}.
     * {@snippet lang=rust :
     *     pub extern "C" fn current_native_bytes() -> u64 {}
     * }
     */
    long current_native_bytes();

    /**
     * Set peak to the current live total and return the peak that was cleared.
     * PROCESS-GLOBAL: this resets the counter shared by all concurrent work in
     * the JVM, so it is not a safe per-task baseline unless the caller
     * serializes the reset against the work it measures. Returns 0 if the
     * library was built without {@code alloc-tracking}.
     * {@snippet lang=rust :
     *     pub extern "C" fn reset_peak_native_bytes() -> u64 {}
     * }
     */
    long reset_peak_native_bytes();
}
