package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/** Pointer result for an owned update-table transaction builder or an engine error. */
public final class ExternResultHandleExclusiveUpdateTableTransactionBuilder
        extends PointerExternResult {
    /** Creates caller-owned result storage for the given native runtime. */
    public ExternResultHandleExclusiveUpdateTableTransactionBuilder(Runtime runtime) {
        super(runtime);
    }
}
