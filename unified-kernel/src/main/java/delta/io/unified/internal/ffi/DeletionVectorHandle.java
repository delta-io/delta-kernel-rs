package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.DvFfiCodes;
import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.HandleAccess;
import delta.io.unified.internal.ffi.OwnedHandle;


import delta.io.unified.DeletionVectorDescriptor;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

import delta.io.unified.exceptions.MemoryCleanupException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveDvDescriptor;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

/**
 * FFI wrapper around a kernel {@code Handle<ExclusiveDvDescriptor>} produced by
 * {@code dv_descriptor_new}.
 *
 * <p>Short-lived handle owned between construction and insertion into a
 * {@link DeletionVectorMapHandle}.
 */
public final class DeletionVectorHandle implements HandleAccess, AutoCloseable {

    private final OwnedHandle<Pointer> handle;

    private DeletionVectorHandle(OwnedHandle<Pointer> handle) {
        this.handle = Objects.requireNonNull(handle, "handle");
    }

    /**
     * Build a FFI descriptor wrapper from a backend-agnostic
     * {@link DeletionVectorDescriptor}.
     *
     * <p>Reads only the five local DV fields. Field validation (storage-type rules,
     * non-negative size / cardinality / offset, inline-vs-offset exclusivity,
     * z85-encoded relative paths, parseable absolute URLs) runs on the kernel side inside
     * {@code DeletionVectorDescriptor::try_new}; violations surface as
     * {@link delta.io.unified.exceptions.RustKernelException} through the FFI shim.
     *
     * <p>TODO: Port {@code getAbsolutePath}/{@code inlineData} onto
     * {@link DeletionVectorDescriptor}.
     *
     * @param descriptor   protocol-shape descriptor to register with the kernel.
     * @param engine       engine wrapper owning {@code engineHandle}; on failure its live error
     *                     callback carries the kernel message (this call takes no per-call
     *                     error allocator).
     * @param engineHandle shared-engine pointer used by the kernel for error reporting.
     * @return wrapper owning the new kernel descriptor handle.
     * @throws delta.io.unified.exceptions.RustKernelException if the kernel rejects the fields.
     */
    public static DeletionVectorHandle create(
            DeletionVectorDescriptor descriptor, EngineErrorSource engine, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();

        int storageTypeCode = descriptor.storageType().ffiCode();
        Optional<Integer> offsetOpt = descriptor.offset();
        boolean hasOffset = offsetOpt.isPresent();
        int offset = hasOffset ? offsetOpt.get() : 0;

        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer pathBuf = scope.allocUtf8(descriptor.pathOrInlineDv());
            ExternResultHandleExclusiveDvDescriptor res =
                new ExternResultHandleExclusiveDvDescriptor(runtime);
            lib.kernel_dv_descriptor_new(
                storageTypeCode,
                pathBuf.pointer(), pathBuf.size(),
                hasOffset,
                offset,
                descriptor.sizeInBytes(),
                descriptor.cardinality(),
                engineHandle,
                res);
            Pointer pointer =
                KernelErrors.unwrapEngineHandleResult("dv_descriptor_new", engine, res);
            OwnedHandle<Pointer> owner = OwnedHandle.acquire(
                pointer, FfiRuntime.lib()::free_dv_descriptor,
                "kernel DV descriptor handle");
            return ResourceCleanup.wrapOwned(owner, () -> new DeletionVectorHandle(owner));
        }
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        return handle.borrow(operation);
    }

    void consumeHandle(Consumer<Pointer> operation) {
        handle.consumeVoid(operation);
    }

    /**
     * Free the descriptor allocation unless it was already moved into a map. Calling
     * {@code close()} twice is a safe no-op.
     */
    @Override
    public void close() {
        try {
            handle.close();
        } catch (Throwable t) {
            throw new MemoryCleanupException(
                "Errored during DV descriptor cleanup: " + t.getMessage(), t);
        }
    }
}
