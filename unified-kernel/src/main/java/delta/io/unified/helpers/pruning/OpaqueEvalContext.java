package delta.io.unified.helpers.pruning;

import delta.io.unified.internal.ffi.bindings.OpaqueEvalPredicateCallback;
import delta.io.unified.internal.ffi.bindings.OpaqueFreeStateCallback;
import delta.io.unified.internal.ffi.OpaqueEvalCallbacks;

import jnr.ffi.Pointer;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/**
 * FFI implementation of opaque predicate evaluation.
 *
 * <p>delta-kernel-rs#2627 has no kernel-side context handle: the engine callbacks
 * are passed by value to {@code visit_predicate_opaque_with_eval} at visit time, and
 * the kernel owns {@code engine_state}, calling {@code free_state} once per opaque
 * predicate when it drops. This impl just holds the three callback objects (kept
 * reachable so the kernel can invoke them mid-scan) plus an allocator for exporting
 * verdict buffers; {@link #close()} releases the allocator after all scans finish.
 *
 * <p>Each eval callback takes {@code args_in} by value (we own it and release its
 * Arrow handles via the import) and uses the out-pointer convention for the result:
 * kernel pre-inits the {@code EngineExecResult<ArrowFFIData>} at {@code out} to
 * {@code Uninit}; we export the verdict {@link BitVector} into the inline
 * {@code Success} payload and set the tag, leaving {@code Uninit} on failure.
 */
public final class OpaqueEvalContext implements OpaqueEvalCallbacks {

    private static final Logger LOG = System.getLogger(OpaqueEvalContext.class.getName());

    /** {@code sizeof(FFI_ArrowArray)} per the Arrow C Data Interface spec. */
    private static final long ARROW_ARRAY_SIZE = 80L;

    // EngineExecResult<ArrowFFIData> = #[repr(C)] enum { Success(ArrowFFIData), Failure(..), Uninit }
    // -> { i32 tag; <pad 4>; <payload union> }. tag 0 = Success; kernel pre-sets Uninit (tag 2).
    // We only ever write Success; failures leave the kernel-preset Uninit, which kernel treats as
    // an error. The Success payload (ArrowFFIData) sits at offset 8, same as the prior layout.
    private static final long EXEC_TAG_OFFSET = 0L;
    private static final long EXEC_PAYLOAD_OFFSET = 8L;
    private static final int EXEC_TAG_SUCCESS = 0;

    private static final RootAllocator ROOT_ALLOCATOR = new RootAllocator();

    private final Map<String, OpaqueEvalHandler> handlers;
    /**
     * Strong references to the callback instances so FFI's runtime-generated
     * trampolines stay reachable while the kernel holds them. The kernel keeps an
     * {@code engine_state} pointing at these for the lifetime of every opaque
     * predicate built from this context.
     */
    private final OpaqueEvalPredicateCallback evalRowsCb;
    private final OpaqueEvalPredicateCallback evalStatsCb;
    private final OpaqueFreeStateCallback freeStateCb;
    private final BufferAllocator allocator;
    private volatile boolean closed;

    public OpaqueEvalContext(Map<String, OpaqueEvalHandler> handlers) {
        this.handlers = Map.copyOf(handlers);
        this.allocator = ROOT_ALLOCATOR.newChildAllocator(
            "OpaqueEvalContext", 0, Long.MAX_VALUE);
        this.evalRowsCb = (st, p, len, args, inv, out) -> evalUpcall(p, len, args, EvalMode.ROW, inv, out);
        this.evalStatsCb = (st, p, len, args, inv, out) -> evalUpcall(p, len, args, EvalMode.STATS, inv, out);
        this.freeStateCb = (engineState) -> { /* no-op: state lives in `this` */ };
    }

    @Override
    public OpaqueEvalPredicateCallback evalRowsCallback() {
        return evalRowsCb;
    }

    @Override
    public OpaqueEvalPredicateCallback evalStatsCallback() {
        return evalStatsCb;
    }

    @Override
    public OpaqueFreeStateCallback freeStateCallback() {
        return freeStateCb;
    }

    /**
     * Release the per-context allocator. Idempotent.
     *
     * <p><b>Contract:</b> close only after every scan built with this context has
     * finished. Closing mid-scan races with kernel invoking the eval callbacks, which
     * export into this allocator.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            allocator.close();
        } catch (Throwable t) {
            // Outstanding buffers mean kernel still holds exported BitVectors
            // (close() called mid-scan). Swallow to avoid masking the primary path.
        }
    }

    /**
     * Shared eval body (reached via the C trampoline). {@code args_in} is now passed
     * by value, and the engine owns it: we import the args batch unconditionally (the
     * import moves the Arrow C Data Interface handles into the imported root, which the
     * try-with-resources then releases) so the handles are freed on every path. On
     * success the verdict {@link BitVector} is written into the out-pointer's
     * {@code EngineExecResult<ArrowFFIData>} as {@code Success}; on any failure
     * {@code out} is left as the kernel-preset {@code Uninit}, which kernel treats as
     * an error.
     *
     * <p>Must never let an exception escape across the FFI boundary; failures are
     * logged and surface as {@code Uninit}.
     */
    private void evalUpcall(Pointer opNamePtr, long opNameLen, Pointer argsIn,
                            EvalMode mode, boolean inverted, Pointer out) {
        String opName = "<unread>";
        long argsArrayAddr = argsIn.address();
        long argsSchemaAddr = argsArrayAddr + ARROW_ARRAY_SIZE;
        // Import first and keep it in the try-with-resources so args_in is released on
        // every exit path (the new ABI hands ownership of args_in to the engine).
        try (ArrowArray inArray = ArrowArray.wrap(argsArrayAddr);
             ArrowSchema inSchema = ArrowSchema.wrap(argsSchemaAddr);
             VectorSchemaRoot args = Data.importVectorSchemaRoot(
                 allocator, inArray, inSchema, null)) {
            opName = readUtf8(opNamePtr, opNameLen);
            OpaqueEvalHandler handler = handlers.get(opName);
            if (handler == null) {
                LOG.log(Level.ERROR,
                    "OpaqueEvalContext (FFI): no handler registered for op `{0}`", opName);
                return;
            }
            BitVector result = handler.evaluate(args, mode, inverted, allocator);
            if (result == null) {
                LOG.log(Level.ERROR,
                    "OpaqueEvalContext (FFI): handler `{0}` returned null vector", opName);
                return;
            }
            try {
                if (result.getValueCount() != args.getRowCount()) {
                    LOG.log(Level.ERROR,
                        "OpaqueEvalContext (FFI): handler `{0}` returned vector of "
                            + "length {1} but args batch had {2} rows",
                        opName, result.getValueCount(), args.getRowCount());
                    return;
                }
                writeSuccess(out, result);
            } finally {
                result.close();
            }
        } catch (Throwable t) {
            LOG.log(Level.ERROR,
                "OpaqueEvalContext (FFI): handler `" + opName + "` threw", t);
        }
    }

    /**
     * Export {@code result} as a top-level boolean array into the inline
     * {@code ArrowFFIData} of {@code *out}'s {@code Success} payload, then set the tag
     * to {@code Success}. Kernel owns the {@code EngineExecResult} storage and reclaims
     * the exported array/schema after importing.
     */
    private void writeSuccess(Pointer out, BitVector result) {
        long base = out.address() + EXEC_PAYLOAD_OFFSET;
        try (ArrowArray outArray = ArrowArray.wrap(base);
             ArrowSchema outSchema = ArrowSchema.wrap(base + ARROW_ARRAY_SIZE)) {
            Data.exportVector(allocator, result, null, outArray, outSchema);
        }
        out.putInt(EXEC_TAG_OFFSET, EXEC_TAG_SUCCESS);
    }

    private static String readUtf8(Pointer ptr, long len) {
        if (ptr == null || len <= 0) {
            return "";
        }
        byte[] bytes = new byte[(int) len];
        ptr.get(0, bytes, 0, (int) len);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
