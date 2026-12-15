package delta.io.unified;

import java.util.Optional;

import delta.io.unified.engine.Engine;
import delta.io.unified.schema.StructType;
import io.delta.kernel.proto.operation.OperationOuterClass.Operation;

/** A kernel-rs scan; its engine must outlive the scan and all scan iterators. */
public interface Scan extends AutoCloseable {
    /**
     * Returns an independently owned reference to this scan's full table snapshot.
     * The caller must close it. It remains usable after this scan or the source snapshot closes.
     * Access requires an open scan and does not reconstruct native state or perform engine I/O.
     * The returned snapshot borrows this scan's engine, which must remain open for native uses.
     */
    Snapshot snapshot();

    String tableRoot();
    StructType logicalSchema();
    StructType physicalSchema();
    CloseableIterator<ScanMetadataBatch> scanMetadata();
    /** Build the metadata plan with the engine that will execute it. */
    Optional<Operation> declarativeMetadataPlan(Engine engine);
    boolean isClosed();

    @Override
    void close();
}
