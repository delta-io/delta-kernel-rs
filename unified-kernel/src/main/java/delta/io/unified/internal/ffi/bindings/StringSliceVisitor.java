package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the visitor parameter of the kernel's
 * {@code string_slice_next}:
 * <pre>
 *   void (*engine_visitor)(NullableCvoid engine_context, struct KernelStringSlice slice);
 * </pre>
 *
 * <p>Slice is split into {@code (Pointer, long)} for the usual ABI reason --
 * see {@link KernelStringSlice} for the canonical explanation.
 */
@FunctionalInterface
public interface StringSliceVisitor {

    @Delegate
    void call(Pointer context, Pointer slicePtr, long sliceLen);
}
