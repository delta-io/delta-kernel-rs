package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.OwnedHandle;

import delta.io.unified.helpers.arrow.ArrowBatch;
import delta.io.unified.engine.Engine;
import delta.io.unified.CloseableIterator;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.NoSuchElementException;
import java.util.Objects;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultArrowFFIData;

/**
 * FFI-backed {@link CloseableIterator} over one commit's Arrow action batches. Drains a kernel
 * {@code FileReadResultIterator} handle batch by batch using ({@code read_result_next} and
 * {@code get_raw_arrow_data}), zero-copy-imports each into a {@link ArrowBatch}, and skips
 * empty batches. Owns the read-iter handle and its own {@link RootAllocator}, both freed in
 * {@link #close()}.
 */
public final class ActionBatchIteratorImpl implements CloseableIterator<ArrowBatch> {

    /** Arrow C Data Interface struct sizes (64-bit, spec-fixed). */
    private static final long FFI_ARROW_ARRAY_SIZE = 80;
    private static final long FFI_ARROW_SCHEMA_SIZE = 72;

    static {
        checkAddressSize();
    }

    private static void checkAddressSize() {
        Runtime runtime = Runtime.getSystemRuntime();
        if (runtime.addressSize() != 8) {
            throw new IllegalStateException(
                "ActionBatchIteratorImpl assumes 8-byte pointers (Arrow C Data Interface struct sizes "
                    + "are pinned to 64-bit layout: ArrowArray=" + FFI_ARROW_ARRAY_SIZE
                    + ", ArrowSchema=" + FFI_ARROW_SCHEMA_SIZE + "). Got addressSize="
                    + runtime.addressSize());
        }
    }

    /** Inline offsets into ArrowFFIData. */
    private static final long ARRAY_OFFSET = 0;
    private static final long SCHEMA_OFFSET = ARRAY_OFFSET + FFI_ARROW_ARRAY_SIZE;

    /**
     * Owned file-read iterator handle; freed by {@code free_read_result_iter} in {@link #close()}.
     */
    private final OwnedHandle<Pointer> readIterHandle;
    private final EngineImpl engine;
    /** Owned Arrow allocator for this iterator's batches; closed in {@link #close()}. */
    private final RootAllocator rootAllocator;
    private boolean closed;

    private ArrowBatch prefetched;
    private ArrowBatch current;
    private boolean done;

    public ActionBatchIteratorImpl(OwnedHandle<Pointer> readIterHandle, EngineImpl engine) {
        this.readIterHandle = Objects.requireNonNull(readIterHandle, "readIterHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.rootAllocator = new RootAllocator(Long.MAX_VALUE);
    }

    @Override
    public synchronized boolean hasNext() {
        if (closed) {
            throw new IllegalStateException("ActionBatchIteratorImpl is closed");
        }
        if (prefetched != null) {
            return true;
        }
        if (done) {
            return false;
        }
        prefetched = fetchNext();
        done = prefetched == null;
        return !done;
    }

    public synchronized ArrowBatch peek() {
        if (!hasNext()) throw new NoSuchElementException("No more action batches");
        return prefetched;
    }

    public synchronized void discardPending() {
        if (prefetched != null) {
            ArrowBatch discarded = prefetched;
            prefetched = null;
            discarded.close();
        }
    }

    @Override
    public synchronized ArrowBatch next() {
        if (!hasNext()) {
            throw new NoSuchElementException("ActionBatchIteratorImpl has no more elements");
        }
        // Commit the field update before closing the previous batch so a close-throw leaves the
        // iterator in a well-defined state.
        ArrowBatch previous = current;
        current = prefetched;
        prefetched = null;
        if (previous != null) {
            closeBatchIfPossible(previous);
        }
        return current;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        // Release any batches this iterator still holds, free the read-iter handle, then close the
        // owned allocator. Chain steps so the first error propagates with the rest suppressed.
        Throwable firstError = null;
        if (prefetched != null) {
            try {
                closeBatchIfPossible(prefetched);
            } catch (Throwable t) {
                firstError = t;
            }
            prefetched = null;
        }
        if (current != null) {
            try {
                closeBatchIfPossible(current);
            } catch (Throwable t) {
                firstError = chain(firstError, t);
            }
            current = null;
        }
        try {
            readIterHandle.close();
        } catch (Throwable t) {
            firstError = chain(firstError, t);
        }
        try {
            rootAllocator.close();
        } catch (Throwable t) {
            firstError = chain(firstError, t);
        }
        if (firstError != null) {
            if (firstError instanceof RuntimeException re) {
                throw re;
            }
            if (firstError instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(
                "Errored during ActionBatchIteratorImpl close: " + firstError.getMessage(), firstError);
        }
    }

    private static Throwable chain(Throwable first, Throwable next) {
        if (first == null) {
            return next;
        }
        first.addSuppressed(next);
        return first;
    }

    /**
     * Close the batch if it implements AutoCloseable (the {@link ArrowBatch} owns the
     * Arrow allocator). Close errors propagate rather than being swallowed (silent close-failure
     * masks Arrow allocator-leak diagnostics).
     */
    private static void closeBatchIfPossible(ArrowBatch batch) {
        batch.close();
    }

    private ArrowBatch fetchNext() {
        DeltaKernelLib lib = FfiRuntime.lib();

        Pointer engineData = readIterHandle.borrowExclusive(
            iter -> CommitRangeFFI.readResultNext(iter, engine));
        if (engineData == null || engineData.address() == 0) {
            return null;  // iterator exhausted
        }

        // get_raw_arrow_data CONSUMES the engineData handle and returns a kernel-allocated
        // ArrowFFIData container that we must always free after importing.
        Pointer rawContainer;
        try (OwnedHandle<Pointer> dataHandle = OwnedHandle.acquire(
                engineData, lib::free_engine_data, "kernel engine-data handle")) {
            ExternResultArrowFFIData result =
                new ExternResultArrowFFIData(FfiRuntime.runtime());
            engine.withHandle(engineHandle -> {
                dataHandle.consumeVoid(
                    data -> CommitRangeFFI.getRawArrowData(data, engineHandle, result));
                return null;
            });
            rawContainer = CommitRangeFFI.unwrapRawArrowData(result, engine);
        }
        try (OwnedHandle<Pointer> containerHandle = OwnedHandle.acquire(
                rawContainer, lib::free_arrow_ffi_data, "kernel Arrow FFI-data container")) {
            return containerHandle.borrow(containerPtr -> {
                long arrayAddr = containerPtr.address() + ARRAY_OFFSET;
                long schemaAddr = containerPtr.address() + SCHEMA_OFFSET;

                BufferAllocator allocator = rootAllocator.newChildAllocator(
                    "ActionBatchIteratorImpl", 0, Long.MAX_VALUE);
                VectorSchemaRoot root = null;
                try {
                    root = Data.importVectorSchemaRoot(
                        allocator,
                        ArrowArray.wrap(arrayAddr),
                        ArrowSchema.wrap(schemaAddr),
                        null);
                    return new ArrowBatch(root, allocator);
                } catch (Throwable failure) {
                    ResourceCleanup.closeSuppressing(root, failure);
                    ResourceCleanup.closeSuppressing(allocator, failure);
                    throw failure;
                }
            });
        }
    }
}
