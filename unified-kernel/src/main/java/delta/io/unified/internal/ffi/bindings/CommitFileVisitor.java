package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** Receives one borrowed {@code FfiCommitFile} pointer during iterator advancement. */
@FunctionalInterface
public interface CommitFileVisitor {

    @Delegate
    void call(Pointer context, Pointer commitFile);
}
