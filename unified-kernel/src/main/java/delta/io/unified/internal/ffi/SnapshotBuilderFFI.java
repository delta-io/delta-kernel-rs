package delta.io.unified.internal.ffi;

import delta.io.unified.SnapshotHint;
import delta.io.unified.FileMeta;
import java.util.List;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleMutableFfiSnapshotBuilder;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedSnapshot;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import jnr.ffi.Pointer;
import jnr.ffi.Struct;

/** Shared snapshot-builder operations. Mutators consume their input on success and failure. */
public final class SnapshotBuilderFFI {
    private SnapshotBuilderFFI() {}

    /** Creates an owned builder for a Kernel URL, borrowing the engine for the call. */
    public static Pointer create(String tableRoot, Pointer engineHandle, EngineErrorSource engine) {
        try (FfiScope scope = FfiScope.confined()) {
            var root = scope.allocUtf8(tableRoot);
            var result = new ExternResultHandleMutableFfiSnapshotBuilder(FfiRuntime.runtime());
            FfiRuntime.lib().kernel_get_snapshot_builder(
                root.pointer(), root.size(), engineHandle, result);
            return KernelErrors.unwrapEngineHandleResult("get_snapshot_builder", engine, result);
        }
    }

    /** Creates an independently owned builder from a borrowed snapshot. */
    public static Pointer fromSnapshot(
            Pointer snapshot, Pointer engineHandle, EngineErrorSource engine) {
        var result = new ExternResultHandleMutableFfiSnapshotBuilder(FfiRuntime.runtime());
        FfiRuntime.lib().kernel_get_snapshot_builder_from(snapshot, engineHandle, result);
        return KernelErrors.unwrapEngineHandleResult("get_snapshot_builder_from", engine, result);
    }

    /** Consumes the builder on success and error; the ID is copied before return. */
    public static ExternResultHandleMutableFfiSnapshotBuilder withCorrelationIdRaw(
            Pointer builder, String correlationId) {
        try (FfiScope scope = FfiScope.confined()) {
            var id = scope.allocUtf8OrEmpty(correlationId);
            var result = new ExternResultHandleMutableFfiSnapshotBuilder(FfiRuntime.runtime());
            FfiRuntime.lib().kernel_snapshot_builder_with_correlation_id(
                builder, id.pointer(), id.size(), result);
            return result;
        }
    }

    /** Consumes a builder and replaces its incremental CRC replay configuration. */
    public static Pointer withIncrementalCrcReplay(Pointer builder, int tag, long budget) {
        return FfiRuntime.lib().kernel_snapshot_builder_with_incremental_crc_replay(
            builder, tag, budget);
    }

    /** Consumes a builder; decode errors after recording consumption. */
    public static ExternResultHandleMutableFfiSnapshotBuilder withLogTailRaw(
            Pointer builder, List<FileMeta> entries) {
        try (FfiScope scope = FfiScope.confined()) {
            var paths = LogPathConverter.pack(scope, FfiRuntime.runtime(), entries);
            var result = new ExternResultHandleMutableFfiSnapshotBuilder(FfiRuntime.runtime());
            FfiRuntime.lib().kernel_snapshot_builder_set_log_tail(
                builder, paths, entries.size(), result);
            return result;
        }
    }

    /** Consumes the builder and returns its replacement pinned to this version. */
    public static Pointer withVersion(Pointer builder, long version) {
        return FfiRuntime.lib().snapshot_builder_with_version(builder, version);
    }

    /** Consumes the builder and returns its replacement with the catalog version cap. */
    public static Pointer withMaxCatalogVersion(Pointer builder, long version) {
        return FfiRuntime.lib().snapshot_builder_with_max_catalog_version(builder, version);
    }

    /**
     * Copies a borrowed hint into the consuming builder. Decode the returned result after
     * recording consumption, including on failure.
     */
    public static ExternResultHandleMutableFfiSnapshotBuilder withSnapshotHintRaw(
            Pointer builder, SnapshotHint hint) {
        try (FfiScope scope = FfiScope.confined()) {
            var input = SnapshotHintConverter.toFfi(scope, FfiRuntime.runtime(), hint);
            var result = new ExternResultHandleMutableFfiSnapshotBuilder(FfiRuntime.runtime());
            FfiRuntime.lib().kernel_snapshot_builder_set_snapshot_hint(
                builder, Struct.getMemory(input), result);
            return result;
        }
    }

    /** Consumes the builder unconditionally and writes the owned Snapshot or error result. */
    public static void buildRaw(Pointer builder, ExternResultHandleSharedSnapshot result) {
        FfiRuntime.lib().kernel_snapshot_builder_build(builder, result);
    }
}
