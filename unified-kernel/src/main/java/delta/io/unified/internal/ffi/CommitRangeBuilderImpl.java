package delta.io.unified.internal.ffi;

import delta.io.unified.CommitRange;
import delta.io.unified.CommitRangeBuilder;
import delta.io.unified.FileMeta;
import delta.io.unified.engine.Engine;
import java.util.List;
import jnr.ffi.Pointer;

/** Consuming builder for the kernel-rs commit range API. */
public final class CommitRangeBuilderImpl implements CommitRangeBuilder {
    private final OwnedHandle<Pointer> handle;
    private final EngineImpl engine;

    private CommitRangeBuilderImpl(OwnedHandle<Pointer> handle, EngineImpl engine) {
        this.handle = handle;
        this.engine = engine;
    }

    public static CommitRangeBuilderImpl create(Engine engine, String tableUrl, long startVersion) {
        if (startVersion < 0) throw new IllegalArgumentException("startVersion must be non-negative");
        EngineImpl engineImpl = (EngineImpl) engine;
        Pointer pointer = engineImpl.withMaterializedHandle(tableUrl, engineHandle ->
                CommitRangeFFI.builderFor(tableUrl, startVersion, engineImpl, engineHandle));
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(
                pointer, FfiRuntime.lib()::free_commit_range_builder, "kernel commit-range builder");
        return ResourceCleanup.wrapOwned(owner, () -> new CommitRangeBuilderImpl(owner, engineImpl));
    }

    @Override
    public CommitRangeBuilder withEndVersion(long version) {
        if (version < 0) throw new IllegalArgumentException("endVersion must be non-negative");
        handle.replace(pointer -> CommitRangeFFI.withEndVersion(pointer, version));
        return this;
    }

    @Override
    public CommitRangeBuilder withMaxCatalogVersion(long version) {
        if (version < 0) throw new IllegalArgumentException("catalog version must be non-negative");
        handle.replace(pointer -> CommitRangeFFI.withMaxCatalogVersion(pointer, version));
        return this;
    }

    @Override
    public CommitRangeBuilder withCommitRangeValidation(boolean enabled) {
        handle.replace(pointer -> CommitRangeFFI.withCommitRangeValidation(pointer, enabled));
        return this;
    }

    @Override
    public CommitRangeBuilder withFailOnDataLoss(boolean enabled) {
        handle.replace(pointer -> CommitRangeFFI.withFailOnDataLoss(pointer, enabled));
        return this;
    }

    @Override
    public CommitRangeBuilder withLogTail(List<FileMeta> files, long maxCatalogVersion) {
        List<FileMeta> entries = List.copyOf(files);
        if (maxCatalogVersion < 0) {
            throw new IllegalArgumentException("catalog version must be non-negative");
        }
        handle.replace(
                pointer -> CommitRangeFFI.withLogTailRaw(pointer, entries, maxCatalogVersion),
                raw -> KernelErrors.unwrapEngineHandleResult(
                        "commit_range_builder_with_log_tail", engine, raw));
        return this;
    }

    @Override
    public CommitRange build() {
        Pointer pointer = CommitRangeFFI.unwrapBuild(engine, handle.consume(CommitRangeFFI::buildRaw));
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(
                pointer, FfiRuntime.lib()::free_commit_range, "kernel commit range");
        return ResourceCleanup.wrapOwned(owner, () -> new CommitRangeImpl(owner, engine));
    }

    @Override
    public void close() {
        handle.close();
    }
}
