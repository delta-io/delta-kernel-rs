package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

/**
 * FFI mapping for {@code struct ExternResultHandleExclusiveRustString} -- the by-value return of
 * the kernel's {@code allocate_kernel_string}.
 *
 * <p>Layout: 4-byte tag + 4-byte padding + 8-byte body. On {@code TAG_OK} the body is the
 * {@code Handle<ExclusiveRustString>} message handle (which the engine then hands back to the
 * kernel inside an {@code EngineExecError}); on {@code TAG_ERR} it is a pointer to an
 * connector error. Declared as a flat {@link Pointer} body rather than a nested
 * the union wrapper for the same reason as the other {@code ExternResult*} struct mappings
 * (FFI's struct-by-value marshalling does not materialize a nested-Union wrapper struct).
 */
public final class ExternResultHandleExclusiveRustString extends PointerExternResult {

    public ExternResultHandleExclusiveRustString(Runtime runtime) {
        super(runtime);
    }
}
