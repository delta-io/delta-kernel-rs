package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** Allocates a connector error from callback-scoped {@code KernelErrorInfo}. */
@FunctionalInterface
public interface AllocateKernelErrorFn {
    /** Copies borrowed diagnostics and returns a connector-owned pointer, or null on failure. */
    @Delegate
    Pointer call(Pointer context, Pointer info);
}
