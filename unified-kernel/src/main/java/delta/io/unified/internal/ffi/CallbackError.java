package delta.io.unified.internal.ffi;

/**
 * Carries the exception an engine callback threw across the kernel FFI boundary.
 *
 * <p>When the kernel calls back into the engine (plan execution, file IO) and the engine fails, the
 * failure is a Java exception. That exception cannot cross into Rust: the boundary conveys only an
 * error code and a message, so the error the kernel hands back names the original failure in its
 * text but no longer holds it. The {@link Throwable} -- its type, its cause chain, its stack trace --
 * is gone.
 *
 * <p>That loss changes behavior, not just diagnostics. Callers classify failures by inspecting causes:
 * Spark decides a streaming query stopped cleanly by looking for an interruption in the chain
 * ({@code StreamExecution.isInterruptionException}), so a cancelled read that arrives with no cause
 * is reported as a query failure instead. For any other failure the engine raised, the frames naming
 * the real culprit are lost too.
 *
 * <p>This holder stashes the exception on the calling thread on its way out, so the error path that
 * later builds the kernel exception can reattach it as the cause. The kernel invokes callbacks
 * synchronously on the calling thread, so a thread-local matches the lifetime exactly: stash and
 * retrieval happen on one thread within one kernel call.
 *
 * <p>{@link #take()} clears the slot, so a stash is attributed to exactly one error and cannot leak
 * into an unrelated later failure; {@link #clear()} drops one that no error claimed.
 */
public final class CallbackError {

    private static final ThreadLocal<Throwable> PENDING = new ThreadLocal<>();

    private CallbackError() {}

    /** Stashes {@code error} as this thread's pending callback failure. */
    public static void set(Throwable error) {
        if (error != null) {
            PENDING.set(error);
        }
    }

    /** Returns and clears this thread's pending callback failure, or null when there is none. */
    public static Throwable take() {
        Throwable pending = PENDING.get();
        if (pending != null) {
            PENDING.remove();
        }
        return pending;
    }

    /** Drops any pending callback failure for this thread without attributing it to an error. */
    public static void clear() {
        PENDING.remove();
    }
}
