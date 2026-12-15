package delta.io.unified;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import delta.io.unified.internal.ffi.ResourceCleanup;

/**
 * An Arrow view of kernel scan metadata, in the kernel's flat scan-row schema.
 * The iterator owns this batch and releases it when the next batch is returned or it closes.
 * Callers may close a batch early, but must not retain its vectors beyond that lifetime.
 */
public final class ScanMetadataBatch implements AutoCloseable {
    private final VectorSchemaRoot data;
    private final BufferAllocator allocator;
    private final Optional<boolean[]> selection;
    private final AtomicBoolean closed = new AtomicBoolean();

    public ScanMetadataBatch(VectorSchemaRoot data, BufferAllocator allocator,
            Optional<boolean[]> selection) {
        this.data = Objects.requireNonNull(data, "data");
        this.allocator = Objects.requireNonNull(allocator, "allocator");
        this.selection = selection.map(boolean[]::clone);
    }

    public VectorSchemaRoot data() {
        if (closed.get()) throw new IllegalStateException("Scan metadata batch is closed");
        return data;
    }

    /** An absent selection means every row is selected. */
    public Optional<boolean[]> selection() {
        return selection.map(boolean[]::clone);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        try {
            data.close();
        } catch (RuntimeException | Error failure) {
            ResourceCleanup.closeSuppressing(allocator, failure);
            throw failure;
        }
        allocator.close();
    }
}
