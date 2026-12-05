package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;

import java.util.function.Function;

/**
 * An object that owns one kernel handle for its lifetime.
 *
 * <p>The operation-scoped accessor keeps the owner reachable until the callback returns. The
 * callback must not return or otherwise retain the pointer because using it after the owner is
 * closed risks a use-after-free. Ownership-transferring operations remain explicit on the
 * concrete wrapper.
 */
public interface HandleAccess {

    /**
     * Run an operation against the borrowed handle this object owns. The operation must not
     * return or otherwise retain the borrowed pointer.
     *
     * @throws IllegalStateException if the owner is already closed or its handle was consumed
     */
    <R> R withHandle(Function<Pointer, R> operation);
}
