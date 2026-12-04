package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.OwnedHandle;



import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.Objects;
import java.util.function.Consumer;

import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.MemoryCleanupException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

/**
 * FFI wrapper around a kernel {@code Handle<ExclusiveDvDescriptorMap>}.
 *
 * <p>Internal callers (currently
 * {@link delta.io.unified.internal.ffi.TransactionImpl#updateDeletionVectors}) build the map
 * by allocating via {@link #create()}, inserting per-file descriptors via
 * {@link #insert(String, DeletionVectorHandle, Pointer)}, and either transferring ownership to
 * a transaction through {@link #transferToTransaction} or releasing via {@link #close()} on
 * the error path.
 */
public final class DeletionVectorMapHandle implements AutoCloseable {

    private final OwnedHandle<Pointer> handle;

    private DeletionVectorMapHandle(OwnedHandle<Pointer> handle) {
        this.handle = Objects.requireNonNull(handle, "handle");
    }

    /**
     * Allocate an empty descriptor map via the kernel. The returned handle is owned by this
     * wrapper until it is either transferred to a transaction or closed.
     */
    public static DeletionVectorMapHandle create() {
        Pointer handle = FfiRuntime.lib().dv_descriptor_map_new();
        if (handle == null) {
            throw new APIException("dv_descriptor_map_new returned null handle");
        }
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(
            handle, FfiRuntime.lib()::free_dv_descriptor_map,
            "kernel DV descriptor-map handle");
        return ResourceCleanup.wrapOwned(owner, () -> new DeletionVectorMapHandle(owner));
    }

    /**
     * Insert a {@link DeletionVectorHandle} into the map under {@code dataFilePath}.
     *
     * <p>The kernel consumes the descriptor on both success and error.
     *
     * @throws delta.io.unified.exceptions.RustKernelException if the kernel rejects the insert
     * @throws IllegalStateException if the map has already been transferred or closed
     */
    public void insert(
            String dataFilePath, DeletionVectorHandle descriptor, EngineErrorSource engine, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer pathBuf = scope.allocUtf8(dataFilePath);
            ExternResultBool res = new ExternResultBool(runtime);
            handle.borrowExclusiveVoid(mapHandle ->
                descriptor.consumeHandle(descriptorHandle ->
                    lib.kernel_dv_descriptor_map_insert(
                        mapHandle,
                        pathBuf.pointer(),
                        pathBuf.size(),
                        descriptorHandle,
                        engineHandle,
                        res)));
            KernelErrors.unwrapEngineResult("dv_descriptor_map_insert", engine, res);
        }
    }

    public void withExclusiveHandle(Consumer<Pointer> operation) {
        handle.borrowExclusiveVoid(operation);
    }

    /**
     * Transfer this map and a kernel-owned scan-metadata iterator into the transaction by
     * calling {@code update_table_txn_update_deletion_vectors}.
     *
     * <p>The kernel consumes both the map and the scan iterator unconditionally (both on OK
     * and ERR). The operation-scoped transfers keep both handles owned by Java if setup fails
     * before native entry, then disarm both owners after the downcall returns.
     *
     * @throws delta.io.unified.exceptions.RustKernelException if the kernel rejects the call
     * @throws IllegalStateException if the map is already transferred or closed
     */
    void transferToTransaction(
            Pointer txnHandle,
            OwnedHandle<Pointer> scanIterHandle,
            EngineErrorSource engine,
            Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultBool res = new ExternResultBool(runtime);
        handle.consumeWith(scanIterHandle,
            (transferredHandle, transferredIterHandle) -> {
                lib.kernel_update_table_txn_update_deletion_vectors(
                    txnHandle, transferredHandle, transferredIterHandle, engineHandle, res);
                return null;
            });
        KernelErrors.unwrapEngineResult("update_table_txn_update_deletion_vectors", engine, res);
    }

    /**
     * Release the map unless it has been transferred to a transaction. Calling {@code close()}
     * twice is a safe no-op.
     */
    @Override
    public void close() {
        try {
            handle.close();
        } catch (Throwable t) {
            throw new MemoryCleanupException(
                "Errored during DV descriptor map cleanup: " + t.getMessage(), t);
        }
    }
}
