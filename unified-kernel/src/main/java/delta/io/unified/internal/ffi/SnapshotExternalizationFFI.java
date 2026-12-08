package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;

import delta.io.unified.SnapshotHint;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedSnapshot;

/** Reconstructs externalized snapshots through the ordinary snapshot builder. */
public final class SnapshotExternalizationFFI {
    private SnapshotExternalizationFFI() {}

    /**
     * Reconstructs the captured version through the snapshot-hint builder.
     * The hint is borrowed for this call. The caller owns the returned snapshot handle.
     */
    static OwnedHandle<Pointer> reconstructSnapshot(
            String tableRoot, SnapshotHint hint, EngineImpl engine, String correlationId) {
        return engine.withMaterializedHandle(tableRoot, engineHandle -> {
            Pointer builder = SnapshotBuilderFFI.create(tableRoot, engineHandle, engine);
            try (OwnedHandle<Pointer> owner = OwnedHandle.acquire(
                    builder, FfiRuntime.lib()::free_snapshot_builder, "kernel snapshot builder")) {
                if (!correlationId.isEmpty()) {
                    owner.replace(handle ->
                        SnapshotBuilderFFI.withCorrelationIdRaw(handle, correlationId),
                        result -> KernelErrors.unwrapEngineHandleResult(
                            "snapshot_builder_with_correlation_id", engine, result));
                }
                owner.replace(handle -> SnapshotBuilderFFI.withVersion(handle, hint.getVersion()));
                var writerFeatures = hint.getProtocol().writerFeatures();
                if (writerFeatures.contains("catalogManaged")
                        || writerFeatures.contains("catalogOwned-preview")) {
                    // Rebuild only the version already authorized by the source snapshot.
                    owner.replace(handle ->
                        SnapshotBuilderFFI.withMaxCatalogVersion(handle, hint.getVersion()));
                }
                owner.replace(handle -> SnapshotBuilderFFI.withSnapshotHintRaw(handle, hint),
                    result -> KernelErrors.unwrapEngineHandleResult(
                        "snapshot_builder_with_snapshot_hint", engine, result));
                ExternResultHandleSharedSnapshot built =
                    new ExternResultHandleSharedSnapshot(FfiRuntime.runtime());
                owner.consumeVoid(handle -> SnapshotBuilderFFI.buildRaw(handle, built));
                return OwnedHandle.acquire(
                    KernelErrors.unwrapEngineHandleResult("snapshot_builder_build", engine, built),
                    FfiRuntime.lib()::free_snapshot, "kernel snapshot handle");
            }
        });
    }

}
