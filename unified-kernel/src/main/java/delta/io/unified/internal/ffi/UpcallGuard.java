package delta.io.unified.internal.ffi;

import java.lang.ref.Reference;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Per-call helper for FFI upcall bodies: exception trapping <em>and</em>
 * {@code @Delegate} closure pinning.
 *
 * <p>FFI generates libffi closures that invoke user-supplied {@code @Delegate}
 * methods from C. Two hazards follow:
 * <ul>
 *   <li>If the Java method throws, the exception unwinds across the C frame --
 *       undefined behavior that typically SIGSEGVs when C continues. Wrap upcall
 *       bodies in {@link #run} / {@link #runWith}; drain with
 *       {@link #rethrowIfPresent(String)} after the kernel returns.</li>
 *   <li>FFI holds each closure's Java callable only via a weak Reference.
 *       Once the JIT treats a local lambda as dead after downcall dispatch, GC
 *       can reclaim it mid-call ({@code NullPointerException: callable is null}).
 *       Drive sync downcalls through {@link #downcall} / {@link #invoke}, which
 *       keep closures strongly reachable from this guard (a live heap object)
 *       for the whole native call. Prefer that over {@code reachabilityFence}:
 *       C2/OSR can evaporate fences on locals in tight loops (JDK-8290892).</li>
 * </ul>
 *
 * <p>Use one guard per kernel call. Prefer {@link #invoke} when the downcall is
 * the only step before draining; use {@link #downcall} then
 * {@link #rethrowIfPresent} when other work (e.g. {@code onKernelHandled}) must
 * run in between. Nested downcalls on the same guard (e.g. schema walk then
 * per-field {@code visit_metadata_map}) accumulate pins so the outer closures
 * stay reachable.
 *
 * <p>Do <em>not</em> use call-site pinning for closures the kernel stores for
 * later use (plan-executor stubs, opaque-eval predicates, engine error
 * callbacks) -- those must be held as fields for their full lifetime.
 *
 * <p>FFI upcalls fire synchronously on the kernel-call thread. Callers must not
 * share a guard across concurrent kernel invocations.
 */
public final class UpcallGuard implements UpcallTrap {

    private Throwable captured;

    /**
     * Closures kept strongly reachable from this heap object for the duration
     * of the (possibly nested) downcall(s). Accumulates; cleared on
     * {@link #close()}.
     */
    private final List<Object> pinned = new ArrayList<>(4);

    /** Run a void callback body; capture any throw without unwinding through C. */
    public void run(Runnable body) {
        try {
            body.run();
        } catch (Throwable t) {
            capture(t);
        }
    }

    /**
     * Run a value-returning callback body; capture any throw and return
     * {@code sentinel} to C so the kernel can finish normally.
     */
    public <T> T runWith(Supplier<T> body, T sentinel) {
        try {
            return body.get();
        } catch (Throwable t) {
            capture(t);
            return sentinel;
        }
    }

    /**
     * Run a synchronous native downcall while keeping {@code closures} strongly
     * reachable via {@link #pinned}. Does not drain captured throws -- call
     * {@link #rethrowIfPresent(String)} afterward (or use {@link #invoke}).
     */
    public void downcall(Runnable downcall, Object... closures) {
        pin(closures);
        try {
            downcall.run();
        } finally {
            // Keep `this` (and thus {@link #pinned}) live across the native call
            // even if the caller never touches the guard again after return.
            Reference.reachabilityFence(this);
        }
    }

    /**
     * Value-returning counterpart of {@link #downcall(Runnable, Object...)}.
     */
    public <T> T downcall(Supplier<T> downcall, Object... closures) {
        pin(closures);
        try {
            return downcall.get();
        } finally {
            Reference.reachabilityFence(this);
        }
    }

    /**
     * {@link #downcall(Runnable, Object...)} then {@link #rethrowIfPresent(String)}.
     */
    public void invoke(String operation, Runnable downcall, Object... closures) {
        downcall(downcall, closures);
        rethrowIfPresent(operation);
    }

    /**
     * {@link #downcall(Supplier, Object...)} then {@link #rethrowIfPresent(String)}.
     */
    public <T> T invoke(String operation, Supplier<T> downcall, Object... closures) {
        T result = downcall(downcall, closures);
        rethrowIfPresent(operation);
        return result;
    }

    private void pin(Object... closures) {
        for (Object closure : closures) {
            if (closure != null) {
                pinned.add(closure);
            }
        }
    }

    /**
     * Per the {@link UpcallTrap} severity rule, an {@link Error} replaces a
     * previously stored {@link Exception} but never the other way around.
     */
    private void capture(Throwable t) {
        if (captured == null || (!(captured instanceof Error) && t instanceof Error)) {
            captured = t;
        }
    }

    /** Re-throw any captured exception after the kernel call returns. */
    @Override
    public void rethrowIfPresent(String operation) {
        Throwable t = captured;
        if (t == null) {
            return;
        }
        captured = null;
        if (t instanceof RuntimeException re) {
            throw re;
        }
        if (t instanceof Error e) {
            throw e;
        }
        throw new UpcallException(operation, t);
    }

    @Override
    public void close() {
        pinned.clear();
        captured = null;
    }

    /**
     * Wraps a checked exception captured inside a FFI upcall. Callers can
     * inspect the cause to determine the original failure.
     */
    public static final class UpcallException extends RuntimeException {
        UpcallException(String operation, Throwable cause) {
            super(operation + ": upcall body failed", cause);
        }
    }
}
