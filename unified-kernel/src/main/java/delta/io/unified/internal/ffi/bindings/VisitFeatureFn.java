package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback mapping for the {@code visit_feature} parameter of the kernel's
 * {@code visit_protocol}:
 * <pre>
 *   void (*visit_feature)(NullableCvoid context, bool is_reader, struct KernelStringSlice feature);
 * </pre>
 *
 * <p>Invoked once per protocol feature. Reader features and writer features
 * arrive interleaved in arbitrary order; the {@code is_reader} flag distinguishes them.
 *
 * <p>The {@code feature} slice is split into {@code (Pointer, long)} for the
 * usual ABI reason -- see {@link KernelStringSlice} for the canonical explanation.
 */
@FunctionalInterface
public interface VisitFeatureFn {

    /**
     * @param context     opaque engine context.
     * @param isReader    true if this is a reader feature, false for writer.
     * @param featurePtr  pointer to the feature name's UTF-8 bytes (kernel-owned, valid
     *                    only for the duration of this call).
     * @param featureLen  length in bytes of the feature name.
     */
    @Delegate
    void call(Pointer context, byte isReader, Pointer featurePtr, long featureLen);
}
