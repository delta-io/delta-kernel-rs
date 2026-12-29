package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for {@code struct ExternResultHandleExclusiveCommitRangeBuilder}. The Java class
 * keeps its historical name because the old and new native result structs have the same layout.
 */
public final class ExternResultHandleMutableFfiCommitRangeBuilder
        extends PointerExternResult {

    public ExternResultHandleMutableFfiCommitRangeBuilder(Runtime runtime) {
        super(runtime);
    }
}
