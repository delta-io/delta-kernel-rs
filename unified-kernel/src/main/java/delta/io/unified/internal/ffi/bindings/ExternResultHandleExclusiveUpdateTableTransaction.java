package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResultHandleExclusiveUpdateTableTransaction}.
 * Same flat tag+body layout as the other ExternResult variants; {@code body}
 * is the {@code HandleExclusiveUpdateTableTransaction} on the OK path or an
 * opaque error pointer on the ERR path.
 */
public final class ExternResultHandleExclusiveUpdateTableTransaction extends PointerExternResult {

    public ExternResultHandleExclusiveUpdateTableTransaction(Runtime runtime) {
        super(runtime);
    }
}
