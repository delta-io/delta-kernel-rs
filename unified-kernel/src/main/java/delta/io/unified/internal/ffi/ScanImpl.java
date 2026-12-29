package delta.io.unified.internal.ffi;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import jnr.ffi.Pointer;
import delta.io.unified.Scan;
import delta.io.unified.Snapshot;
import delta.io.unified.engine.Engine;
import delta.io.unified.internal.schema.SchemaConstructor;
import delta.io.unified.schema.StructType;
import io.delta.kernel.proto.operation.OperationOuterClass.Operation;

/** Owns the shared scan handle and keeps the originating engine reachable. */
public final class ScanImpl implements Scan, HandleAccess {
    private final OwnedHandle<Pointer> handle;
    private final EngineImpl engine;
    private final AtomicBoolean closed = new AtomicBoolean();

    public ScanImpl(OwnedHandle<Pointer> handle, EngineImpl engine) {
        this.handle = Objects.requireNonNull(handle, "handle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    public Snapshot snapshot() {
        return withHandle(scan -> {
            String root = ScanFFI.tableRoot(scan);
            return SnapshotImpl.fromOwnedPointer(
                root, engine, FfiRuntime.lib().scan_snapshot(scan));
        });
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        if (closed.get()) throw new IllegalStateException("Scan is closed");
        return handle.borrow(operation);
    }

    @Override public String tableRoot() { return withHandle(ScanFFI::tableRoot); }
    @Override public StructType logicalSchema() { return withHandle(ScanFFI::walkLogicalSchema); }
    @Override public StructType physicalSchema() { return withHandle(ScanFFI::walkPhysicalSchema); }

    public <S, F> S schema(boolean physical, SchemaConstructor<S, F> constructor) {
        return withHandle(scan -> {
            var lib = FfiRuntime.lib();
            Pointer schema = physical ? lib.scan_physical_schema(scan)
                : lib.scan_logical_schema(scan);
            try {
                return SchemaWalk.walkSchema(schema, lib, constructor);
            } finally {
                lib.free_schema(schema);
            }
        });
    }

    @Override
    public ScanMetadataIteratorImpl scanMetadata() {
        Pointer iterator = withHandle(scan -> engine.withHandle(
            engineImpl -> ScanFFI.scanMetadataIterInit(engine, engineImpl, scan)));
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(iterator,
            FfiRuntime.lib()::free_scan_metadata_iter, "kernel scan-metadata iterator handle");
        return ResourceCleanup.wrapOwned(owner, () -> new ScanMetadataIteratorImpl(owner, engine));
    }

    @Override
    public Optional<Operation> declarativeMetadataPlan(Engine planEngine) {
        EngineImpl planEngineImpl = (EngineImpl) Objects.requireNonNull(
            planEngine, "planEngine");
        return planEngineImpl.withMaterializedHandle(tableRoot(), engineImpl ->
            withHandle(scan -> ScanFFI.scanDeclarativeMetadataPlan(engineImpl, scan)));
    }

    @Override public boolean isClosed() { return closed.get(); }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) handle.close();
    }
}
