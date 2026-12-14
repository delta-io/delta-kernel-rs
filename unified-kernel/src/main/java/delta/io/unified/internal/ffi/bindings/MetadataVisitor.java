package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** Receives a borrowed metadata action valid only during this callback. */
@FunctionalInterface
public interface MetadataVisitor {
    @Delegate
    void call(Pointer context, Pointer metadata);
}
