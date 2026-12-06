package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResultHandleExclusiveDvDescriptor}. Same flat
 * tag+body layout as the other ExternResult variants; {@code body} is the
 * {@code HandleExclusiveDvDescriptor} on the OK path or an opaque error pointer on the
 * ERR path.
 */
public final class ExternResultHandleExclusiveDvDescriptor extends PointerExternResult {

    public ExternResultHandleExclusiveDvDescriptor(Runtime runtime) {
        super(runtime);
    }
}
