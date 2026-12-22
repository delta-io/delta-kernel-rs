package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>>}.
 *
 * <p>Layout matches every other ExternResult variant: 4-byte tag + 4-byte
 * padding + 8-byte body. The body holds the {@code CreateTableBuilder}
 * pointer on the OK side or a pointer to an connector error on the err
 * side. See {@link ExternResultHandleSharedExternEngine} for the rationale
 * on the flat (non-nested-union) layout.
 */
public final class ExternResultHandleExclusiveCreateTableTransactionBuilder extends PointerExternResult {

    public ExternResultHandleExclusiveCreateTableTransactionBuilder(Runtime runtime) {
        super(runtime);
    }
}
