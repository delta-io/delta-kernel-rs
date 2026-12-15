package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the opaque-eval {@code free_state} destructor
 * ({@code void (*)(void *engine_state)}). Kernel invokes it exactly once, on any
 * thread, when the opaque predicate built from the callbacks (and its
 * data-skipping clones) drops. We route engine state through Java captures, so
 * this is a no-op.
 */
@FunctionalInterface
public interface OpaqueFreeStateCallback {
    @Delegate
    void call(Pointer engineState);
}
