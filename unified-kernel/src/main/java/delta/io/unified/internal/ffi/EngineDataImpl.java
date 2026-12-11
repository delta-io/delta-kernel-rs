package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.OwnedHandle;

import com.google.common.annotations.VisibleForTesting;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.function.Consumer;

import delta.io.unified.exceptions.MemoryCleanupException;

import delta.io.unified.helpers.arrow.ArrowFFIData;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveEngineData;
import delta.io.unified.internal.ffi.bindings.FfiScope;

/**
 * Wraps a kernel {@code HandleExclusiveEngineData} produced by handing
 * {@code get_engine_data} an Arrow C-data pair supplied by the caller.
 *
 * <p>Lifecycle: a {@link OwnedHandle} owns the engine-data handle until it is either closed or
 * transferred to the kernel via {@code add_files} / {@code remove_files}. The kernel takes
 * ownership unconditionally on add/remove (even on failure), so a failed native call still leaves
 * this wrapper disarmed.
 *
 * <p>{@code get_engine_data} consumes the {@code FFI_ArrowArray} on success and on error and
 * only borrows the {@code FFI_ArrowSchema}; {@link #getEngineData} releases the schema.
 */
public final class EngineDataImpl implements delta.io.unified.EngineData {

    private final OwnedHandle<Pointer> dataHandle;

    @FunctionalInterface
    public interface GetEngineDataCall {
        void invoke(
            Pointer array,
            Pointer schema,
            ErrorCallback errorCallback,
            ExternResultHandleExclusiveEngineData result);
    }

    /**
     * Hand the Arrow C-data pair to the kernel via {@code get_engine_data}. The returned
     * {@link EngineDataImpl} owns the kernel handle, which owns the array. This factory takes
     * ownership of {@code ffiData} on entry and closes it on every path, which releases the
     * borrowed schema, and also the array if the kernel never received it.
     */
    public static EngineDataImpl getEngineData(Pointer engineHandle, ArrowFFIData ffiData) {
        return getEngineData(
            engineHandle, ffiData,
            (array, schema, errors, result) -> FfiRuntime.lib()
                .kernel_get_engine_data(array, schema, errors.allocators(), result),
            handle -> FfiRuntime.lib().free_engine_data(handle));
    }

    /**
     * Test seam for {@link #getEngineData(Pointer, ArrowFFIData)}: invokes {@code downcall} in
     * place of {@code get_engine_data} and frees the returned handle with {@code destructor}. A
     * {@code downcall} that consumes the array must move it (mark the source struct released),
     * as the shim does.
     */
    @VisibleForTesting
    public static EngineDataImpl getEngineData(
            Pointer engineHandle,
            ArrowFFIData ffiData,
            GetEngineDataCall downcall,
            Consumer<Pointer> destructor) {
        OwnedHandle<Pointer> owner = null;
        try {
            try (ArrowFFIData owned = ffiData; FfiScope scope = FfiScope.confined()) {
                Runtime runtime = FfiRuntime.runtime();
                ErrorCallback errCb = new ErrorCallback(scope, runtime);
                ExternResultHandleExclusiveEngineData res =
                    new ExternResultHandleExclusiveEngineData(runtime);
                downcall.invoke(
                    Pointer.wrap(runtime, owned.getArray().memoryAddress()),
                    Pointer.wrap(runtime, owned.getSchema().memoryAddress()),
                    errCb,
                    res);
                Pointer dataHandle = KernelErrors.unwrapHandle("get_engine_data", res, errCb);
                owner = OwnedHandle.acquire(dataHandle, destructor, "kernel engine-data handle");
            }
            return new EngineDataImpl(owner);
        } catch (Throwable failure) {
            ResourceCleanup.closeSuppressing(owner, failure);
            throw failure;
        }
    }

    private EngineDataImpl(OwnedHandle<Pointer> dataHandle) {
        this.dataHandle = dataHandle;
    }

    /**
     * Hand this engine data to the kernel as a batch of files to add. The
     * kernel takes ownership of the handle unconditionally. Caller must not
     * reuse this {@link EngineDataImpl} after this call.
     */
    public void addFiles(Consumer<OwnedHandle<Pointer>> transfer) {
        transfer.accept(dataHandle);
    }

    @FunctionalInterface
    public interface RemoveFilesTransfer {
        void accept(OwnedHandle<Pointer> data, Pointer engine, Pointer selection, long length);
    }

    /**
     * Hand this engine data to the kernel as a batch of files to remove.
     * The kernel consumes the
     * handle unconditionally; selectionVector may be null/empty (treated
     * as "select all rows").
     */
    public void removeFiles(
            RemoveFilesTransfer transfer, Pointer engineHandle, boolean[] selectionVector) {
        // Marshal before transferring ownership so allocation failures remain recoverable.
        try (FfiScope scope = FfiScope.confined()) {
            Pointer svPtr;
            long svLen;
            if (selectionVector == null || selectionVector.length == 0) {
                svPtr = null;
                svLen = 0;
            } else {
                svLen = selectionVector.length;
                svPtr = scope.alloc(svLen).pointer();
                for (int i = 0; i < selectionVector.length; i++) {
                    svPtr.putByte(i, (byte) (selectionVector[i] ? 1 : 0));
                }
            }
            transfer.accept(dataHandle, engineHandle, svPtr, svLen);
        }
    }

    void consumeHandle(Consumer<Pointer> operation) {
        dataHandle.consumeVoid(operation);
    }

    @Override
    public void close() {
        try {
            dataHandle.close();
        } catch (Throwable failure) {
            throw new MemoryCleanupException(
                "EngineDataImpl close failed", failure);
        }
    }

}
