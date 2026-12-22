package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for an engine eval callback ({@code eval_pred_rows} or
 * {@code eval_pred_stats}). Uses the out-pointer convention: kernel pre-inits
 * {@code *out} to {@code EngineExecResult::Uninit} and the delegate writes
 * {@code Success(ArrowFFIData)} into it on success, leaving {@code Uninit} on
 * failure (which kernel treats as an error). The {@code kernel_helpers.c} trampoline
 * forwards {@code out} unchanged (the Java side knows the layout and writes it
 * directly) and forwards {@code args_in} -- now passed to the trampoline by value --
 * as a pointer to its local copy. The by-value {@code KernelStringSlice} op_name is
 * split into {@code (Pointer, long)} per the SysV-ABI trick used elsewhere (see
 * error allocator).
 */
@FunctionalInterface
public interface OpaqueEvalPredicateCallback {

    /**
     * @param engineState the C-side {@code EvalCtx*} (unused by Java; state lives in captures)
     * @param opNamePtr   pointer to UTF-8 op-name bytes; valid only for this call
     * @param opNameLen   length in bytes of the op name
     * @param argsIn      pointer to the by-value {@code ArrowFFIData} args batch (the engine
     *                    owns it and must release both Arrow handles -- the import does so)
     * @param inverted    whether kernel is evaluating {@code NOT op(args)}
     * @param out         pointer to a kernel-owned {@code EngineExecResult<ArrowFFIData>}
     *                    (pre-set to {@code Uninit}) to write the result into
     */
    @Delegate
    void call(Pointer engineState,
              Pointer opNamePtr, long opNameLen,
              Pointer argsIn,
              boolean inverted,
              Pointer out);
}
