package delta.io.unified.internal.ffi;

import java.util.List;
import java.util.Objects;

import jnr.ffi.Pointer;

import delta.io.unified.FileMeta;
import delta.io.unified.IncrementalReplay;
import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotBuilder;
import delta.io.unified.SnapshotHint;
import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedSnapshot;
import delta.io.unified.internal.ffi.bindings.FfiIncrementalReplay_Tag;

/** Owns a consuming native snapshot builder and retains its error allocator. */
public final class SnapshotBuilderImpl implements SnapshotBuilder {
    private final OwnedHandle<Pointer> handle;
    private final EngineImpl engine;
    private final String tableUrl;

    private SnapshotBuilderImpl(OwnedHandle<Pointer> handle, EngineImpl engine, String tableUrl) {
        this.handle = handle;
        this.engine = engine;
        this.tableUrl = tableUrl;
    }

    public static SnapshotBuilderImpl create(Engine engine, String tableUrl) {
        EngineImpl impl = (EngineImpl) Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(tableUrl, "tableUrl");
        return impl.withMaterializedHandle(tableUrl, e ->
            acquire(SnapshotBuilderFFI.create(tableUrl, e, impl), impl, tableUrl));
    }

    public static SnapshotBuilderImpl fromSnapshot(Engine engine, Snapshot snapshot) {
        EngineImpl impl = (EngineImpl) Objects.requireNonNull(engine, "engine");
        SnapshotImpl source = (SnapshotImpl) Objects.requireNonNull(snapshot, "snapshot");
        String tableUrl = source.tableRoot();
        return impl.withMaterializedHandle(tableUrl, e -> source.withHandle(impl, s ->
            acquire(SnapshotBuilderFFI.fromSnapshot(s, e, impl), impl, tableUrl)));
    }

    private static SnapshotBuilderImpl acquire(Pointer pointer, EngineImpl engine, String url) {
        var owner = OwnedHandle.acquire(pointer, FfiRuntime.lib()::free_snapshot_builder,
            "kernel snapshot builder");
        return ResourceCleanup.wrapOwned(owner, () -> new SnapshotBuilderImpl(owner, engine, url));
    }

    @Override public SnapshotBuilder withCorrelationId(String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        engine.withHandle(e -> {
            handle.replace(p -> SnapshotBuilderFFI.withCorrelationIdRaw(p, correlationId),
                result -> KernelErrors.unwrapEngineHandleResult(
                    "snapshot_builder_with_correlation_id", engine, result));
            return null;
        });
        return this;
    }

    @Override public SnapshotBuilder atVersion(long version) {
        nonNegative(version, "version");
        handle.replace(p -> SnapshotBuilderFFI.withVersion(p, version));
        return this;
    }

    @Override public SnapshotBuilder withIncrementalCrcReplay(IncrementalReplay mode) {
        Objects.requireNonNull(mode, "mode");
        int tag = switch (mode.getKind()) {
            case DISABLED -> FfiIncrementalReplay_Tag.FfiIncrementalReplayDisabled;
            case UP_TO_COMMITS -> FfiIncrementalReplay_Tag.FfiIncrementalReplayUpToCommits;
            case UNLIMITED -> FfiIncrementalReplay_Tag.FfiIncrementalReplayUnlimited;
        };
        long budget = mode.getKind() == IncrementalReplay.Kind.UP_TO_COMMITS
            ? mode.maxCommits() : 0;
        handle.replace(p -> SnapshotBuilderFFI.withIncrementalCrcReplay(p, tag, budget));
        return this;
    }

    @Override public SnapshotBuilder withMaxCatalogVersion(long version) {
        nonNegative(version, "catalog version");
        handle.replace(p -> SnapshotBuilderFFI.withMaxCatalogVersion(p, version));
        return this;
    }

    @Override public SnapshotBuilder withLogTail(List<FileMeta> files) {
        var entries = List.copyOf(files);
        engine.withHandle(e -> {
            handle.replace(p -> SnapshotBuilderFFI.withLogTailRaw(p, entries),
                result -> KernelErrors.unwrapEngineHandleResult(
                    "snapshot_builder_with_log_tail", engine, result));
            return null;
        });
        return this;
    }

    @Override public SnapshotBuilder withSnapshotHint(SnapshotHint hint) {
        Objects.requireNonNull(hint, "hint");
        engine.withHandle(e -> {
            handle.replace(p -> SnapshotBuilderFFI.withSnapshotHintRaw(p, hint),
                result -> KernelErrors.unwrapEngineHandleResult(
                    "snapshot_builder_with_snapshot_hint", engine, result));
            return null;
        });
        return this;
    }

    @Override public Snapshot build() {
        return engine.withHandle(e -> {
            var result = new ExternResultHandleSharedSnapshot(FfiRuntime.runtime());
            handle.consumeVoid(p -> SnapshotBuilderFFI.buildRaw(p, result));
            return SnapshotImpl.fromOwnedPointer(tableUrl, engine,
                KernelErrors.unwrapEngineHandleResult("snapshot_builder_build", engine, result));
        });
    }

    @Override public void close() { handle.close(); }

    private static void nonNegative(long version, String name) {
        if (version < 0) throw new IllegalArgumentException(name + " must be non-negative");
    }
}
