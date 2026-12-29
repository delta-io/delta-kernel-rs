package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback mapping for the kernel's {@code CExecuteOpFn} typedef:
 * <pre>
 *   typedef void (*CExecuteOpFn)(NullableCvoid context,
 *                                struct KernelBytesSlice plan_proto,
 *                                struct EngineExecResult_CPlanResult *out);
 * </pre>
 *
 * <p>The engine hands this callback to {@link DeltaKernelLib#get_plan_executor}. The kernel
 * then invokes it whenver plan execution is requested, passing the proto-serialized plan and an
 * {@code out} pointer for the engine to populate.
 */
@FunctionalInterface
public interface CExecuteOpFn {

    /**
     * @param context  opaque context pointer originally passed to {@code get_plan_executor}
     *                 (may be {@code null})
     * @param planPtr  pointer to the proto-serialized plan bytes; valid only for this call
     * @param planLen  length in bytes of the plan bytes (may be 0)
     * @param out      pointer to the kernel-owned, {@code Uninit}-initialized
     *                 {@code EngineExecResult<CPlanResult>} to populate
     */
    @Delegate
    void call(Pointer context, Pointer planPtr, long planLen, Pointer out);
}
