package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for {@code struct ExternResultNullableCvoid}: tag + nullable
 * void* body. Used by {@code get_domain_metadata}, where the actual string
 * flows back through the {@code AllocateStringFn} callback and the OK body
 * is a {@code NullableCvoid} that callers normally discard.
 */
public final class ExternResultNullableCvoid extends PointerExternResult {

    public ExternResultNullableCvoid(Runtime runtime) {
        super(runtime);
    }
}
