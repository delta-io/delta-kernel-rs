package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the trampoline-flattened {@code visit_clustering_columns} call, invoked once
 * per clustering column in domain order.
 *
 * <p>The kernel's callback takes two {@code KernelStringSlice} parameters by value, which
 * FFI cannot marshal. The {@code kernel_visit_clustering_columns} trampoline in
 * {@code native-ffi/kernel_helpers.c} splits each into a {@code (Pointer, long)} pair. See
 * {@link KernelStringSlice} for the ABI rationale.
 *
 * <p>{@code typeTag} is the kernel's compact type encoding; {@code precision} and {@code scale}
 * are meaningful only for the decimal tag. Slices are kernel-owned and valid only for the
 * duration of the call, so the Java side must copy the bytes out before returning.
 */
@FunctionalInterface
public interface ClusteringColumnFn {

    @Delegate
    void call(
        Pointer ctx,
        Pointer logicalPtr,  long logicalLen,
        Pointer physicalPtr, long physicalLen,
        byte typeTag,
        byte precision,
        byte scale
    );
}
