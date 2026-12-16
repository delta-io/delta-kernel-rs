package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ScanFFI;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.OwnedHandle;

import delta.io.unified.ScanMetadataBatch;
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
import java.util.Optional;


import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;

/**
 * FFI-backed {@code Scan.getScanFiles} iterator. Drives the kernel's
 * {@code scan_metadata_iter_init} + {@code scan_metadata_next_arrow} pipeline,
 * importing each batch via Arrow Java's {@code Data.importVectorSchemaRoot}.
 *
 * <p>The kernel's {@code ScanMetadataArrowResult} struct, laid out per the
 * Arrow C Data Interface, is:
 * <pre>
 *   FFI_ArrowArray  array;            // 80 bytes (10 fields * 8)
 *   FFI_ArrowSchema schema;           // 72 bytes ( 9 fields * 8)
 *   KernelBoolSlice selection_vector; // 16 bytes (ptr + len)
 *   CTransforms*    transforms;       //  8 bytes (opaque)
 * </pre>
 * The engine reads inline arrays at {@code body+0} (array) and {@code body+80}
 * (schema), then the selection vector at {@code body+152} ({@code ptr} + 8 bytes
 * of {@code len}). Arrow Java's {@code ArrowArray.wrap} / {@code ArrowSchema.wrap}
 * accept those addresses directly and consume the Arrow buffers via the C Data
 * Interface release-callback move semantics. After the import, the engine frees
 * the (now-empty-container) {@code ScanMetadataArrowResult} via
 * {@code free_scan_metadata_arrow_result}.
 */
public final class ScanMetadataIteratorImpl implements CloseableIterator<ScanMetadataBatch> {

    /**
     * Standard Arrow C Data Interface struct sizes on a 64-bit platform. Per the
     * spec (https://arrow.apache.org/docs/format/CDataInterface.html):
     *   ArrowArray  = 5 * int64 + 5 * pointer = 80 bytes
     *   ArrowSchema = 4 * pointer + 1 * int64 + 4 * pointer = 72 bytes
     * The constants here are the spec-fixed sizes; the {@link #checkAddressSize}
     * static-init guard verifies the runtime is 64-bit before any iterator runs.
     */
    private static final long FFI_ARROW_ARRAY_SIZE = 80;
    private static final long FFI_ARROW_SCHEMA_SIZE = 72;

    static {
        checkAddressSize();
    }

    private static void checkAddressSize() {
        Runtime runtime = Runtime.getSystemRuntime();
        if (runtime.addressSize() != 8) {
            throw new IllegalStateException(
                "ScanMetadataIteratorImpl assumes 8-byte pointers (Arrow C Data Interface "
                    + "struct sizes are pinned to 64-bit layout: ArrowArray=" + FFI_ARROW_ARRAY_SIZE
                    + ", ArrowSchema=" + FFI_ARROW_SCHEMA_SIZE + "). Got addressSize="
                    + runtime.addressSize());
        }
    }

    /** Inline offsets into ScanMetadataArrowResult. */
    private static final long ARRAY_OFFSET = 0;
    private static final long SCHEMA_OFFSET = ARRAY_OFFSET + FFI_ARROW_ARRAY_SIZE;
    private static final long SELECTION_VECTOR_OFFSET =
        SCHEMA_OFFSET + FFI_ARROW_SCHEMA_SIZE;
    /** KernelBoolSlice: pointer + uintptr_t. */
    private static final long BOOL_SLICE_PTR_OFFSET = 0;
    private static final long BOOL_SLICE_LEN_OFFSET = 8;

    private final OwnedHandle<Pointer> iterHandle;
    private final EngineImpl engine;
    /** Owned Arrow allocator for this iterator's batches; closed in {@link #close()}. */
    private final RootAllocator rootAllocator;
    private boolean closed;

    private ScanMetadataBatch prefetched;
    private ScanMetadataBatch current;
    private boolean done;

    public ScanMetadataIteratorImpl(
            OwnedHandle<Pointer> iterHandle,
            EngineImpl engine) {
        this.iterHandle = Objects.requireNonNull(iterHandle, "iterHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.rootAllocator = new RootAllocator(Long.MAX_VALUE);
    }

    @Override
    public synchronized boolean hasNext() {
        if (closed) {
            throw new IllegalStateException("ScanMetadataIteratorImpl is closed");
        }
        if (prefetched != null) {
            return true;
        }
        if (done) {
            return false;
        }
        if (engine.isClosed()) {
            throw new IllegalStateException(
                "Scan iterator advanced after the engine was closed; the kernel "
                    + "pointer this iterator calls into has been freed. Keep the "
                    + "engine open until after the iterator drains.");
        }
        prefetched = fetchNext();
        done = prefetched == null;
        return !done;
    }

    @Override
    public synchronized ScanMetadataBatch next() {
        if (!hasNext()) {
            throw new NoSuchElementException("ScanMetadataIteratorImpl has no more elements");
        }
        // Commit the field update before closing the previous batch. If close throws,
        // the iterator is still in a well-defined state (current points at the new
        // batch, prefetched is null) rather than pointing at a just-closed zombie.
        ScanMetadataBatch previous = current;
        current = prefetched;
        prefetched = null;
        if (previous != null) {
            closeBatchIfPossible(previous);
        }
        return current;
    }

    /** Inspect the pending batch without invalidating the previously returned batch. */
    public synchronized ScanMetadataBatch peek() {
        if (!hasNext()) throw new NoSuchElementException("No more scan metadata");
        return prefetched;
    }

    /** Discard a pending batch without invalidating the previously returned batch. */
    public synchronized void discardPending() {
        ScanMetadataBatch pending = peek();
        prefetched = null;
        pending.close();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        // Chain every close step so the kernel iter is always released even if a
        // batch close throws; propagate the first error with subsequent ones
        // attached as suppressed.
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
                if (firstError != null) {
                    firstError.addSuppressed(t);
                } else {
                    firstError = t;
                }
            }
            current = null;
        }
        try {
            iterHandle.close();
        } catch (Throwable t) {
            if (firstError != null) {
                firstError.addSuppressed(t);
            } else {
                firstError = t;
            }
        }
        try {
            rootAllocator.close();
        } catch (Throwable t) {
            if (firstError != null) {
                firstError.addSuppressed(t);
            } else {
                firstError = t;
            }
        }
        if (firstError != null) {
            if (firstError instanceof RuntimeException re) {
                throw re;
            }
            if (firstError instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(
                "Errored during ScanMetadataIteratorImpl close: " + firstError.getMessage(),
                firstError);
        }
    }

    private static void closeBatchIfPossible(ScanMetadataBatch batch) {
        batch.close();
    }

    private ScanMetadataBatch fetchNext() {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();

        Pointer rawResult = iterHandle.borrow(iter ->
            engine.withHandle(engineHandle ->
                ScanFFI.scanMetadataNextArrow(iter, engine, engineHandle)));
        if (rawResult == null || rawResult.address() == 0) {
            return null;  // iterator exhausted
        }

        try (OwnedHandle<Pointer> resultHandle = OwnedHandle.acquire(
                rawResult, lib::free_scan_metadata_arrow_result,
                "kernel scan-metadata Arrow result")) {
            return resultHandle.borrow(resultPtr -> {
                long arrayAddr = resultPtr.address() + ARRAY_OFFSET;
                long schemaAddr = resultPtr.address() + SCHEMA_OFFSET;
                // Read inline KernelBoolSlice {ptr, len}
                long boolPtrAddr =
                    resultPtr.getAddress(SELECTION_VECTOR_OFFSET + BOOL_SLICE_PTR_OFFSET);
                long boolLen = resultPtr.getLong(SELECTION_VECTOR_OFFSET + BOOL_SLICE_LEN_OFFSET);

                if (boolLen < 0 || boolLen > Integer.MAX_VALUE) {
                    throw new IllegalStateException(
                        "Invalid scan selection vector length: " + boolLen);
                }
                Optional<boolean[]> selectionVector;
                if (boolLen == 0) {
                    selectionVector = Optional.empty();
                } else {
                    boolean[] bits = new boolean[(int) boolLen];
                    if (boolPtrAddr != 0) {
                        Pointer src = Pointer.wrap(runtime, boolPtrAddr);
                        byte[] tmp = new byte[(int) boolLen];
                        src.get(0, tmp, 0, tmp.length);
                        for (int i = 0; i < bits.length; i++) {
                            bits[i] = tmp[i] != 0;
                        }
                    }
                    selectionVector = Optional.of(bits);
                }

                BufferAllocator allocator = rootAllocator.newChildAllocator(
                    "ScanMetadataIteratorImpl", 0, Long.MAX_VALUE);
                VectorSchemaRoot root = null;
                try {
                    root = Data.importVectorSchemaRoot(
                        allocator,
                        ArrowArray.wrap(arrayAddr),
                        ArrowSchema.wrap(schemaAddr),
                        null);
                    return new ScanMetadataBatch(root, allocator, selectionVector);
                } catch (Throwable failure) {
                    ResourceCleanup.closeSuppressing(root, failure);
                    ResourceCleanup.closeSuppressing(allocator, failure);
                    throw failure;
                }
            });
        }
    }
}
