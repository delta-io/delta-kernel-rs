package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResultHandleExclusiveEngineData}.
 * Returned by {@code get_engine_data} on the OK path; the body is a
 * {@code HandleExclusiveEngineData} the engine must release with
 * {@code free_engine_data}.
 */
public final class ExternResultHandleExclusiveEngineData extends PointerExternResult {

    public ExternResultHandleExclusiveEngineData(Runtime runtime) {
        super(runtime);
    }
}
