package delta.io.unified.helpers.arrow;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import delta.io.unified.internal.ffi.ResourceCleanup;

/**
 * An owned Arrow view of kernel engine data. Its iterator releases it on the next call to
 * next(), or on close(). Calling hasNext() does not invalidate the previous batch.
 */
public final class ArrowBatch implements AutoCloseable {
    private final VectorSchemaRoot data;
    private final BufferAllocator allocator;
    private final AtomicBoolean closed = new AtomicBoolean();

    public ArrowBatch(VectorSchemaRoot data, BufferAllocator allocator) {
        this.data = Objects.requireNonNull(data, "data");
        this.allocator = Objects.requireNonNull(allocator, "allocator");
    }

    public VectorSchemaRoot data() {
        if (closed.get()) throw new IllegalStateException("Arrow batch is closed");
        return data;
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
