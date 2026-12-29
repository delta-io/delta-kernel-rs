package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** Receives borrowed hint state whose nested pointers are valid only during the callback. */
@FunctionalInterface
public interface SnapshotHintVisitor {
    @Delegate
    void call(Pointer context, Pointer hint);
}
