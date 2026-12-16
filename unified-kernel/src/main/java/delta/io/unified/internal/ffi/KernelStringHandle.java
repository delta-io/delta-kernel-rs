package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.logging.Level;
import java.util.logging.Logger;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveRustString;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

/**
 * Allocation of kernel-owned {@code ExclusiveRustString} handles via
 * {@code kernel_allocate_kernel_string}.
 *
 * <p>Callers decide how to treat a {@code null} result: some may degrade to an
 * uninitialized internal error, while callers where {@code null} carries meaning
 * (e.g. decoded as success) must not return it and should use
 * {@link #allocateErrorHandleOrHalt}.
 */
public final class KernelStringHandle {

    private static final Logger LOG = Logger.getLogger(KernelStringHandle.class.getName());

    /** sysexits.h EX_SOFTWARE: internal software error. Halt code for a failed error-handle alloc. */
    private static final int EX_SOFTWARE = 70;

    private KernelStringHandle() {}

    /**
     * Allocate a kernel string handle for {@code message}. Returns {@code null} if
     * allocation fails for any reason.
     */
    public static Pointer allocateOrNull(String message) {
        try {
            Runtime runtime = FfiRuntime.runtime();
            DeltaKernelLib lib = FfiRuntime.lib();
            try (FfiScope scope = FfiScope.confined(); UpcallGuard guard = new UpcallGuard()) {
                ErrorCallback errCb = new ErrorCallback(scope, runtime);
                ScopedPointer msgPtr = (ScopedPointer) scope.allocUtf8OrEmpty(message);
                ExternResultHandleExclusiveRustString res =
                    new ExternResultHandleExclusiveRustString(runtime);
                guard.downcall(() -> lib.kernel_allocate_kernel_string(
                    msgPtr.pointer(), msgPtr.size(), errCb.allocators(), res), errCb);
                if (res.tag() != ExternResult.TAG_OK) {
                    return null;
                }
                return res.value();
            }
        } catch (Throwable t) {
            LOG.log(Level.WARNING, "Failed to allocate kernel string handle", t);
            return null;
        }
    }

    /**
     * Allocate a kernel error-string handle for {@code message}, halting the JVM if
     * allocation fails. Use where a {@code null} handle would be misread as success --
     * e.g. a catalog commit callback returns {@code null} to signal commit success, so a
     * {@code null} on allocation failure would mark a rejected commit as durable. Halt
     * instead: a crash is recoverable, a false success signal is not.
     */
    public static Pointer allocateErrorHandleOrHalt(String message) {
        Pointer handle = allocateOrNull(message);
        if (handle != null) {
            return handle;
        }
        System.err.println(
            "FATAL: could not allocate a kernel error-string handle; halting to avoid "
                + "reporting a rejected commit as successful");
        // halt (not exit) skips shutdown hooks and finalizers, which could themselves
        // block or attempt further commits. Fully qualified: this class imports a different Runtime type.
        java.lang.Runtime.getRuntime().halt(EX_SOFTWARE);
        throw new AssertionError("unreachable: Runtime.halt does not return");
    }
}
