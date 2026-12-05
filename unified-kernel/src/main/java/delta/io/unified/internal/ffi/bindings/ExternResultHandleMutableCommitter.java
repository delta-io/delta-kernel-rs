package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

/**
 * FFI mapping for {@code struct ExternResultHandleMutableCommitter} -- the by-value
 * return of the kernel's {@code get_uc_committer}, wrapped by the shim into an
 * {@code @Out} parameter.
 *
 * <p>Layout: 4-byte tag + 4-byte padding + 8-byte body. On {@code TAG_OK} the body
 * is a {@code Handle<MutableCommitter>} and on {@code TAG_ERR} it is a pointer to an
 * connector error. Declared as a flat {@link Pointer} body (not a nested
 * the union wrapper) for the same reason as the other {@code ExternResult*}
 * mappings -- FFI's struct-by-value marshalling does not materialize a nested-Union
 * wrapper struct.
 */
public final class ExternResultHandleMutableCommitter extends PointerExternResult {

    public ExternResultHandleMutableCommitter(Runtime runtime) {
        super(runtime);
    }
}
