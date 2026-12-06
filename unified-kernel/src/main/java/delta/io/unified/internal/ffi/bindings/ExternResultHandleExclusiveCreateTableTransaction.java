package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResult<Handle<ExclusiveCreateTableTransaction>>}.
 *
 * <p>Layout matches every other ExternResult variant: 4-byte tag + 4-byte
 * padding + 8-byte body. The body holds the {@code CreateTransaction}
 * pointer on the OK side or a pointer to an connector error on the err
 * side.
 */
public final class ExternResultHandleExclusiveCreateTableTransaction extends PointerExternResult {

    public ExternResultHandleExclusiveCreateTableTransaction(Runtime runtime) {
        super(runtime);
    }
}
