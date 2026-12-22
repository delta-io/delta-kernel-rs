package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.bindings.OpaqueEvalPredicateCallback;
import delta.io.unified.internal.ffi.bindings.OpaqueFreeStateCallback;

/**
 * Internal SPI backing the public opaque predicate evaluation context.
 *
 * <p>delta-kernel-rs#2627 passes the engine callbacks by value to
 * {@code visit_predicate_opaque_with_eval} at visit time (there is no kernel-side
 * context handle), so this exposes the three callbacks the visitor hands over. FFI
 * is the sole Rust backend, so they are typed directly. The implementation must keep
 * these objects reachable until {@link #close()} -- the kernel invokes them while a
 * scan built from the context is running.
 */
public interface OpaqueEvalCallbacks extends AutoCloseable {

    /** Row-time evaluation callback. */
    OpaqueEvalPredicateCallback evalRowsCallback();

    /** Stats-based (file-pruning) evaluation callback. */
    OpaqueEvalPredicateCallback evalStatsCallback();

    /** Destructor callback the kernel invokes once per opaque predicate built from this context. */
    OpaqueFreeStateCallback freeStateCallback();

    /** Close once: release the context-owned allocator after all scans have finished. */
    @Override
    void close();
}
