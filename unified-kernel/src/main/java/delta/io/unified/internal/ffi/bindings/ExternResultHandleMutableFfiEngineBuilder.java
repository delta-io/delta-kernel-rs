package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's
 * {@code ExternResult<Handle<ExclusiveEngineBuilder>>}. The Java class keeps its historical name
 * because the old and new native result structs have the same FFI layout.
 *
 * <p>Layout matches every other ExternResult variant: 4-byte tag + 4-byte
 * padding + 8-byte body. The body holds the engine-builder handle on the OK
 * side or a pointer to an connector error on the err side. See
 * {@link ExternResultHandleSharedExternEngine} for the rationale on the flat
 * (non-nested-union) layout.
 */
public final class ExternResultHandleMutableFfiEngineBuilder extends PointerExternResult {

    public ExternResultHandleMutableFfiEngineBuilder(Runtime runtime) {
        super(runtime);
    }
}
