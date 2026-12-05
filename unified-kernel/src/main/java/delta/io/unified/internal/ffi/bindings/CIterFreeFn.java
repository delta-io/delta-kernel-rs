package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback mapping for the kernel's {@code CIterFreeFn} typedef:
 * <pre>
 *   typedef void (*CIterFreeFn)(NullableCvoid state);
 * </pre>
 *
 * <p>Releases an engine plan iterator's state. The kernel invokes this exactly once, after it
 * finishes draining the iterator (or abandons it).
 */
@FunctionalInterface
public interface CIterFreeFn {

    /**
     * @param state opaque engine iterator-state pointer (typically {@code null})
     */
    @Delegate
    void call(Pointer state);
}
