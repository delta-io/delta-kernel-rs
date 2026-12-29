package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for {@code struct ExternResultHandleExclusiveSnapshotBuilder}. The Java class keeps
 * its historical name because the old and new native result structs have the same FFI layout.
 */
public final class ExternResultHandleMutableFfiSnapshotBuilder extends PointerExternResult {

    public ExternResultHandleMutableFfiSnapshotBuilder(Runtime runtime) {
        super(runtime);
    }
}
