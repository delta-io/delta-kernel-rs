package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/** FFI mapping for {@code struct ExternResultHandleSharedScanMetadataIterator}.
 *  Same flat layout as the other ExternResult variants (tag + Pointer body). */
public final class ExternResultHandleSharedScanMetadataIterator extends PointerExternResult {

    public ExternResultHandleSharedScanMetadataIterator(Runtime runtime) {
        super(runtime);
    }
}
