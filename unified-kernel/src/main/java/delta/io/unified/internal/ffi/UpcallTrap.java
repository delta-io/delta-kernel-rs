package delta.io.unified.internal.ffi;

/**
 * Per-call sink for exceptions thrown inside FFI upcall stubs.
 *
 * <p>Throwables that escape a Java upcall body cannot safely unwind across the
 * native frame: the C stack does not honor Java's exception machinery and the
 * undefined behavior typically crashes the JVM or corrupts the libffi
 * closure. Upcall bodies capture any throw into the trap, return cleanly
 * to the native frame, and the bridge call site invokes
 * {@link #rethrowIfPresent(String)} after the kernel downcall returns to
 * surface the original failure to the caller.
 *
 * <p>One trap is owned by one bridge call.
 *
 * <p>Severity rule: implementations must ensure an {@link Error} replaces a
 * previously stored {@link Exception}, but never the other way around --
 * JVM-level failures should not be silently masked by less-severe exceptions.
 */
public interface UpcallTrap extends AutoCloseable {

    /**
     * If a previous upcall captured a throw on this trap, clear it and
     * re-throw. No-op otherwise.
     *
     * <p>Must be called on the same thread as the kernel downcall, immediately
     * after the downcall returns.
     *
     * @param opName name of the operation surrounding this drain.
     *     Implementations may include it in wrapped exception messages; the
     *     captured Throwable is rethrown as-is where possible so its original
     *     stack trace is preserved.
     */
    void rethrowIfPresent(String opName);

    /**
     * Release any per-trap state. Safe to call multiple times. Bridge call
     * sites use {@code try-with-resources} around the trap.
     */
    @Override
    void close();
}
