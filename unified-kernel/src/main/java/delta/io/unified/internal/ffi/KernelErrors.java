package delta.io.unified.internal.ffi;

import java.util.Objects;
import java.util.Optional;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import delta.io.unified.exceptions.KernelError;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.exceptions.RustKernelException;

/** Decodes native results. */
public class KernelErrors {
    protected KernelErrors() {}

    public static <T> T unwrap(String operation, ExternResult<T> result) {
        return unwrap(result, (etype, tag) -> tagError(operation, etype, tag));
    }

    public static <T> T unwrap(
            String operation, ExternResult<T> result, ErrorCallback errorCallback) {
        Objects.requireNonNull(errorCallback, "errorCallback");
        return unwrap(result, (etype, tag) -> tagError(operation, etype, tag, errorCallback));
    }

    public static Pointer unwrapHandle(String operation, ExternResult<Pointer> result) {
        return requireHandle(operation, unwrap(operation, result));
    }

    public static Pointer unwrapHandle(
            String operation,
            ExternResult<Pointer> result,
            ErrorCallback errorCallback) {
        return requireHandle(operation, unwrap(operation, result, errorCallback));
    }

    public static <T> T unwrapEngineResult(
            String operation, EngineErrorSource engine, ExternResult<T> result) {
        return unwrap(
            result, (etype, tag) -> decodeEngineError(operation, engine, etype, tag));
    }

    public static Pointer unwrapEngineHandleResult(
            String operation, EngineErrorSource engine, ExternResult<Pointer> result) {
        return requireHandle(operation, unwrapEngineResult(operation, engine, result));
    }

    private static Pointer requireHandle(String operation, Pointer handle) {
        return Objects.requireNonNull(handle, operation + " returned a null handle");
    }

    public static boolean isError(ExternResult<?> result) {
        return Objects.requireNonNull(result, "result").tag() != ExternResult.TAG_OK;
    }

    @FunctionalInterface
    private interface ResultFailure {
        RuntimeException decode(int etype, int tag);
    }

    private static <T> T unwrap(ExternResult<T> result, ResultFailure failure) {
        Objects.requireNonNull(result, "result");
        int tag = result.tag();
        if (tag == ExternResult.TAG_OK) {
            return result.value();
        }
        int etype = readEtype(FfiRuntime.runtime(), result.errorAddress());
        throw failure.decode(etype, tag);
    }

    /**
     * Best-effort etype decode from an ExternResult error-body {@link Pointer}.
     * Returns {@code -1} if the body is null/zero or the read throws.
     */
    public static int readEtype(Pointer body) {
        try {
            if (body != null && body.address() != 0) {
                return body.getInt(0);
            }
        } catch (Throwable ignored) {
            // best-effort; the caller still surfaces the tag-level diagnostic.
        }
        return -1;
    }

    /**
     * Best-effort etype decode from a raw error-body address. Used by
     * ExternResulti64 callers where the body is an i64 (not a Pointer struct).
     */
    public static int readEtype(Runtime runtime, long bodyAddr) {
        try {
            if (bodyAddr != 0) {
                return Pointer.wrap(runtime, bodyAddr).getInt(0);
            }
        } catch (Throwable ignored) {
            // best-effort etype decode.
        }
        return -1;
    }

    /**
     * Build a {@link RustKernelException} for a Rust failure. The etype is decoded to a variant
     * name in the synthesized message.
     */
    public static RustKernelException tagError(String op, int etype, int tag) {
        return withCallbackCause(
            new RustKernelException(op, etype, fallbackMessage(op, etype, tag)));
    }

    /**
     * Build the native error variant, preferring the kernel-supplied message
     * captured by {@code errCb}, consuming it on the calling thread. Falls back to the
     * etype-based diagnostic when no callback message is available.
     *
     * <p>Many kernel entry points do not take an explicit error allocator
     * argument; for those the kernel re-uses the engine's stashed allocator,
     * so the message reaches the engine through a path the bridge cannot
     * always see. Callers that wire a fresh callback into the call site can
     * pass it here so its captured message takes precedence over the
     * etype-only fallback.
     */
    public static RustException tagError(
            String op, int etype, int tag, ErrorCallback errCb) {
        if (errCb != null && errCb.hadError()) {
            return errCb.toException(op);
        }
        return withCallbackCause(
            new RustKernelException(op, etype, fallbackMessage(op, etype, tag)));
    }

    /**
     * Build the low-level {@link RustKernelException} when the message is already known (e.g.
     * from an error allocator callback). Uses a synthesized fallback when {@code message}
     * is null.
     */
    public static RustKernelException tagError(String op, int etype, String message) {
        String effectiveMessage = message != null
            ? message
            : op + " failed (etype=" + etype + "): no kernel message";
        return withCallbackCause(new RustKernelException(op, etype, effectiveMessage));
    }

    /**
     * Reattaches the engine-callback exception, if one is pending, as {@code error}'s cause.
     *
     * <p>A Java exception cannot cross the FFI boundary, so callback failures arrive here as a
     * kernel error plus a message. {@link CallbackError} stashed the original exception
     * before returning to Rust. Restoring it keeps interrupt handling visible to Spark streaming.
     *
     * <p>The stash is consumed once. Kernel-raised failures find no callback exception and are
     * returned unchanged.
     */
    static <E extends RustException> E withCallbackCause(E error) {
        Throwable callbackError = CallbackError.take();
        if (callbackError != null && error.getCause() == null) {
            error.initCause(callbackError);
        }
        return error;
    }

    private static String fallbackMessage(String op, int etype, int tag) {
        return op + " failed: " + etypeName(etype)
            + " (etype=" + etype + ", tag=" + tag + ")";
    }


    public static RustException decodeEngineError(
            String op, EngineErrorSource engine, int etype, int tag) {
        return decodeEngineCarrier(op, engine, etype, tag);
    }

    public static RustException decodeEngineCarrier(
            String op, EngineErrorSource engine, int etype, int tag) {
        if (engine != null) {
            Optional<RustException> error = engine.lastEngineError(op);
            if (error.isPresent()) {
                return error.get();
            }
        }
        return tagError(op, etype, tag);
    }

    public static String etypeName(int etype) {
        KernelError variant = KernelError.fromDiscriminant(etype);
        return variant == KernelError.UNRECOGNIZED ? "UnknownEtype" : variant.name();
    }
}
