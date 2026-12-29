package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Union;

/**
 * FFI mapping for {@code struct ExternResultHandleSharedExternEngine}.
 *
 * <p>Layout: 4-byte tag + 4-byte padding + 8-byte body. The body holds either
 * the engine handle (when tag==TAG_OK) or a pointer to a connector error
 * (when tag==TAG_ERR). We declare the body as a flat {@link Pointer} rather
 * than a nested {@link Union} because FFI's struct-by-value return
 * marshalling does not materialize the wrapper {@code Struct}
 * instance when the return type contains a nested Union (returns null).
 * A flat layout-equivalent struct works.
 */
public final class ExternResultHandleSharedExternEngine extends PointerExternResult {

    public ExternResultHandleSharedExternEngine(Runtime runtime) {
        super(runtime);
    }
}
