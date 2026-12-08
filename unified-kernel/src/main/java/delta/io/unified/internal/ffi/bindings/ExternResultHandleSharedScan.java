package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/** FFI mapping for {@code struct ExternResultHandleSharedScan}. Same flat layout
 *  as the other ExternResult variants (tag + Pointer body). */
public final class ExternResultHandleSharedScan extends PointerExternResult {

    public ExternResultHandleSharedScan(Runtime runtime) {
        super(runtime);
    }
}
