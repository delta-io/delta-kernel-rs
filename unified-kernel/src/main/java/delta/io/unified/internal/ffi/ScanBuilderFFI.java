package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ExternResult;


import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedScan;

/**
 * Static downcall wrappers for the kernel's {@code MutableScanBuilder} API
 * surface used by the FFI backend. {@link #createBuilder} and {@link #build}
 * live here; the predicate and read-schema mutators are inlined into
 * ScanBuilderImpl alongside their visitor receiver because the
 * kernel call needs the receiver guard and engine-cleanup machinery in scope.
 */
public final class ScanBuilderFFI {

    private ScanBuilderFFI() {}

    /**
     * Allocate a fresh kernel scan builder bound to {@code snapshotHandle}.
     * The kernel returns the handle directly (no ExternResult); caller owns
     * it until {@link #build} consumes it.
     */
    public static Pointer createBuilder(Pointer snapshotHandle) {
        return FfiRuntime.lib().scan_builder(snapshotHandle);
    }

    /**
     * Consume {@code builderHandle} to materialize a scan. The kernel takes
     * ownership of the builder regardless of outcome.
     *
     * <p>{@code engine} is the wrapper owning {@code engineHandle}; on failure its live error
     * callback carries the kernel message (this call takes no per-call error allocator).
     */
    static void buildRaw(
            Pointer builderHandle,
            Pointer engineHandle,
            ExternResultHandleSharedScan result) {
        FfiRuntime.lib().kernel_scan_builder_build(builderHandle, engineHandle, result);
    }
}
