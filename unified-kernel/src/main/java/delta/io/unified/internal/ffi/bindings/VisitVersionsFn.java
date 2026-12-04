package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback mapping for the {@code visit_versions} parameter of the kernel's
 * {@code visit_protocol}:
 * <pre>
 *   void (*visit_versions)(NullableCvoid context, int32_t min_reader, int32_t min_writer);
 * </pre>
 *
 * <p>Invoked exactly once per {@code visit_protocol} call, before any
 * {@code visit_feature} invocations, with the protocol's minimum reader and
 * writer versions.
 */
@FunctionalInterface
public interface VisitVersionsFn {

    /**
     * @param context     opaque engine context pointer threaded through the
     *                    {@code visit_protocol} call -- typically null.
     * @param minReader   minimum reader version the protocol requires.
     * @param minWriter   minimum writer version the protocol requires.
     */
    @Delegate
    void call(Pointer context, int minReader, int minWriter);
}
