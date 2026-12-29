package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Memory;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.lang.ref.Cleaner;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

import delta.io.unified.internal.ffi.FfiRuntime;

/**
 * FFI-backed arena. Tracks every {@link Memory#allocateDirect(Runtime, int)} allocation; on
 * {@link #close} drops the strong refs so GC reclaims the underlying memory.
 *
 * <p>The code that creates a scope owns its lifetime and must close it on both normal and
 * exceptional exit, typically with try-with-resources, after all native uses have completed.
 * Helpers receiving a scope borrow it: they must not close it, and pointers allocated within it
 * must not be used after the scope closes.
 *
 * <p>Two flavors, mirroring FFM's {@code Arena.ofConfined()} / {@code Arena.ofShared()}:
 * <ul>
 *   <li>{@link #confined()} -- pointers may be accessed only from the constructing thread; every
 *       access asserts it. This is the default; use it for the per-call scopes that back a single
 *       FFI call.</li>
 *   <li>{@link #shared()} -- the thread assertion is dropped, so pointers may be accessed from any
 *       thread. For native memory whose lifetime and access legitimately cross threads (an
 *       engine's persistent {@code allocate_error_fn} buffer). Allocate up front, typically once,
 *       on the creating thread -- concurrent allocation is not supported; only later access is
 *       cross-thread, and making those accesses safe against each other is the caller's job:
 *       trivial for a fixed-size buffer written in a single aligned store, as the error callback
 *       does.</li>
 * </ul>
 *
 * <p>A {@link Cleaner} logs a warning if the scope is GC'd unclosed; set
 * {@code -Ddelta.kernel.kernel.scope.leakTrace=true} to capture the open call site.
 *
 * <p>FFI has no {@code Memory.free}, so close cannot eagerly free; the underlying memory is
 * reclaimed by GC once the scope drops its strong refs.
 */
public final class FfiScope implements AutoCloseable {

    /** Size of a (pointer, length) string slice on the supported 64-bit ABI. */
    public static final long SLICE_BYTES = 2L * Long.BYTES;

    private static final Logger LOG = Logger.getLogger(FfiScope.class.getName());

    private static final boolean LEAK_TRACING =
        Boolean.getBoolean("delta.kernel.kernel.scope.leakTrace");

    /** Process-wide cleaner; lazy-initialized on first scope construction. */
    private static final Cleaner CLEANER = Cleaner.create();

    private final Runtime runtime;
    /** When {@code true}, every pointer access must run on {@link #ownerThread}. */
    private final boolean confined;
    /** The owner thread for a confined scope; {@code null} for a shared scope. */
    private final Thread ownerThread;
    /**
     * Strong references to every native allocation owned by this scope. Held
     * to keep the underlying {@code DirectByteBuffer}s reachable until close.
     * Shared with {@link CleanupState} so the cleaner can also drop the refs
     * if the scope is GC'd without being closed.
     */
    private final List<Pointer> allocations;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final CleanupState cleanupState;
    private final Cleaner.Cleanable cleanable;

    private FfiScope(Runtime runtime, boolean confined) {
        this.runtime = runtime;
        this.confined = confined;
        this.ownerThread = confined ? Thread.currentThread() : null;
        this.allocations = new ArrayList<>();
        // fillInStackTrace is non-trivial in tight FFI loops; stays opt-in.
        Throwable openTrace = LEAK_TRACING ? new Throwable("scope opened here") : null;
        this.cleanupState = new CleanupState(this.allocations, openTrace);
        this.cleanable = CLEANER.register(this, cleanupState);
    }

    /**
     * Open a confined scope using the process-wide FFI runtime. Most callers
     * should use this overload -- the runtime is a singleton tied to the
     * loaded kernel library.
     */
    public static FfiScope confined() {
        return new FfiScope(FfiRuntime.runtime(), true);
    }

    /**
     * Open a confined scope against an explicit runtime. Exposed for tests
     * that exercise the scope without booting the full kernel library.
     */
    public static FfiScope confined(Runtime runtime) {
        return new FfiScope(runtime, true);
    }

    /**
     * Open a shared scope using the process-wide FFI runtime -- pointer accessors are not
     * thread-confined. See the class doc for the contract; use only for native memory that is
     * legitimately accessed cross-thread.
     */
    public static FfiScope shared() {
        return new FfiScope(FfiRuntime.runtime(), false);
    }

    /** Open a shared scope against an explicit runtime. Exposed for tests. */
    public static FfiScope shared(Runtime runtime) {
        return new FfiScope(runtime, false);
    }

    /**
     * Allocate {@code bytes} bytes of zero-initialized native memory.
     *
     * @throws IllegalArgumentException if {@code bytes <= 0} or
     *     {@code bytes > Integer.MAX_VALUE} (FFI's {@code allocateDirect}
     *     caps at 2GB by signature).
     * @throws IllegalStateException if the scope is closed or accessed from a
     *     non-owning thread.
     */
    public ScopedPointer alloc(long bytes) {
        checkConfinement();
        checkOpen();
        if (bytes <= 0) {
            throw new IllegalArgumentException(
                "alloc requires a positive byte count, got: " + bytes);
        }
        if (bytes > Integer.MAX_VALUE) {
            // allocateDirect(Runtime, int) caps at 2GB by signature.
            throw new IllegalArgumentException(
                "alloc above 2GB not supported on FFI backend, got: " + bytes);
        }
        Pointer ptr = Memory.allocateDirect(runtime, (int) bytes);
        // FFI's allocateDirect zero-init is per-backend; explicit zeroFill is portable.
        zeroFill(ptr, bytes);
        allocations.add(ptr);
        cleanupState.markUsed();
        return new ScopedPointer(this, ptr, bytes);
    }

    /**
     * Allocate a native buffer holding {@code s} encoded as UTF-8 (no NUL
     * terminator). The returned pointer's {@link ScopedPointer#size} is the
     * UTF-8 byte length, suitable for direct use as the {@code len} argument
     * of a {@code (ptr, len)} kernel-slice call.
     *
     * @throws NullPointerException if {@code s} is null.
     * @throws IllegalArgumentException if {@code s} is empty -- callers should
     *     reject the empty case upstream.
     * @throws IllegalStateException if the scope is closed or accessed from a
     *     non-owning thread.
     */
    public ScopedPointer allocUtf8(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0) {
            throw new IllegalArgumentException(
                "allocUtf8 rejects empty string; reject upstream");
        }
        ScopedPointer p = alloc(bytes.length);
        p.putBytes(0, bytes, 0, bytes.length);
        return p;
    }

    /**
     * Like {@link #allocUtf8} but tolerates the empty string. For {@code ""},
     * returns a non-null pointer whose {@link ScopedPointer#size()} is 0,
     * which the kernel accepts as a valid zero-length {@code (ptr, 0)} slice
     * (the same representation a {@link KernelStringSlice} carries for an empty
     * string).
     *
     * <p>Use only where an empty value is a legal kernel input -- string
     * literals, engine-option / table-property values. Keep
     * {@link #allocUtf8} for paths, field names, and option keys, where empty
     * signals a caller bug worth surfacing.
     *
     * @throws NullPointerException if {@code s} is null.
     * @throws IllegalStateException if the scope is closed or accessed from a
     *     non-owning thread.
     */
    public ScopedPointer allocUtf8OrEmpty(String s) {
        if (s.isEmpty()) {
            // alloc(0) is rejected; back the slice with a 1-byte slot but expose
            // size 0 so the kernel sees a non-null (ptr, 0) slice.
            ScopedPointer slot = alloc(1);
            return new ScopedPointer(this, slot.pointer(), 0);
        }
        return allocUtf8(s);
    }

    /**
     * Allocate contiguous UTF-8 string slices and their backing buffers in this scope.
     * The list must be non-empty; strings may be empty but must not be null.
     */
    public ScopedPointer allocStringSlices(List<String> strings) {
        ScopedPointer slices = alloc(strings.size() * SLICE_BYTES);
        for (int i = 0; i < strings.size(); i++) {
            ScopedPointer utf8 = allocUtf8OrEmpty(strings.get(i));
            slices.putAddress(i * SLICE_BYTES, utf8.address());
            slices.putLong(i * SLICE_BYTES + Long.BYTES, utf8.size());
        }
        return slices;
    }

    /**
     * Allocate borrowed FfiColumnName entries and their UTF-8 path segments in this scope.
     * Returns null for an empty column list; empty paths and segments retain their lengths.
     */
    public Pointer allocColumnPaths(List<List<String>> columns) {
        if (columns.isEmpty()) {
            return null;
        }
        Pointer paths = alloc(columns.size() * SLICE_BYTES).pointer();
        for (int column = 0; column < columns.size(); column++) {
            List<String> path = columns.get(column);
            Pointer segments = path.isEmpty() ? null : allocStringSlices(path).pointer();
            paths.putPointer(column * SLICE_BYTES, segments);
            paths.putLong(column * SLICE_BYTES + Long.BYTES, path.size());
        }
        return paths;
    }

    /**
     * Allocate a native buffer holding a copy of {@code bytes}. The returned
     * pointer's {@link ScopedPointer#size()} is {@code bytes.length}, suitable
     * for direct use as the {@code len} argument of a {@code (ptr, len)} kernel
     * byte-slice call. Tolerates an empty array by returning a non-null pointer
     * whose {@link ScopedPointer#size()} is 0 -- the kernel accepts this as a
     * valid zero-length {@code (ptr, 0)} slice (mirrors
     * {@link #allocUtf8OrEmpty}).
     *
     * @throws NullPointerException if {@code bytes} is null.
     * @throws IllegalStateException if the scope is closed or accessed from a
     *     non-owning thread.
     */
    public ScopedPointer allocBytes(byte[] bytes) {
        if (bytes.length == 0) {
            // alloc(0) is rejected; back the slice with a 1-byte slot but expose
            // size 0 so the kernel sees a non-null (ptr, 0) slice.
            ScopedPointer slot = alloc(1);
            return new ScopedPointer(this, slot.pointer(), 0);
        }
        ScopedPointer p = alloc(bytes.length);
        p.putBytes(0, bytes, 0, bytes.length);
        return p;
    }

    /**
     * Return a {@code &mut Handle<T>} for {@code handle}: a pointer to scope-owned memory
     * holding the handle address, for Rust setters that take the handle by mutable reference
     * rather than by value.
     */
    public ScopedPointer toMutRef(long handle) {
        ScopedPointer ref = alloc(Long.BYTES);
        ref.putAddress(0, handle);
        return ref;
    }

    private static void zeroFill(Pointer ptr, long bytes) {
        ptr.setMemory(0, bytes, (byte) 0);
    }

    /** @return false once {@link #close} has been called. */
    public boolean isOpen() {
        return !closed.get();
    }

    @Override
    public void close() {
        // Confinement check before the CAS. For a confined scope a cross-thread close must leave
        // it unchanged, not flip closed=true and leak the cleanable; for a shared scope this is a
        // no-op, so any thread may close (an engine closes its shared scope at teardown).
        checkConfinement();
        if (!closed.compareAndSet(false, true)) {
            return;  // idempotent
        }
        // Mark the cleanup state as explicitly-closed BEFORE invoking the
        // Cleaner. Cleanable.clean() runs CleanupState.run() synchronously --
        // if closedExplicitly is still false at entry, run() would log a
        // bogus "leaked: closed implicitly via Cleaner" warning even though
        // the close was explicit.
        cleanupState.markClosedExplicitly();
        cleanable.clean();
    }

    /**
     * Internal: throw if this scope is closed. Package-private so
     * {@link ScopedPointer} can guard each accessor.
     */
    void checkOpen() {
        if (closed.get()) {
            throw new IllegalStateException("FfiScope is already closed");
        }
    }

    /**
     * Internal: for a confined scope, throw if invoked from a thread other than the owner; for a
     * shared scope, a no-op. Package-private so {@link ScopedPointer} can enforce confinement on
     * every pointer access.
     */
    void checkConfinement() {
        if (!confined) {
            return;
        }
        Thread current = Thread.currentThread();
        if (current != ownerThread) {
            throw new IllegalStateException(
                "FfiScope is confined to thread '" + ownerThread.getName()
                    + "' but was accessed from '" + current.getName() + "'");
        }
    }

    /**
     * Cleanup action: invoked by {@link #close} (eager) or by the
     * {@link Cleaner} (GC'd unclosed). Static to avoid pinning the scope --
     * required by the {@link Cleaner} contract.
     */
    private static final class CleanupState implements Runnable {
        private final List<Pointer> allocations;
        private final Throwable openTrace;
        private boolean closedExplicitly = false;
        private int allocationCount = 0;

        CleanupState(List<Pointer> allocations, Throwable openTrace) {
            this.allocations = allocations;
            this.openTrace = openTrace;
        }

        synchronized void markUsed() {
            allocationCount++;
        }

        /**
         * Flag the state as explicitly closed; called by
         * {@link FfiScope#close} before triggering the cleaner so
         * {@link #run} skips the implicit-close leak warning.
         */
        synchronized void markClosedExplicitly() {
            closedExplicitly = true;
        }

        @Override
        public synchronized void run() {
            if (!allocations.isEmpty() && !closedExplicitly) {
                if (LEAK_TRACING) {
                    LOG.log(Level.WARNING,
                        "FfiScope leaked: closed implicitly via Cleaner, "
                            + allocationCount + " allocation(s) reclaimed by GC. "
                            + "Open call site below.",
                        openTrace);
                } else {
                    LOG.warning(
                        "FfiScope leaked: closed implicitly via Cleaner, "
                            + allocationCount + " allocation(s) reclaimed by GC. "
                            + "Set -Ddelta.kernel.kernel.scope.leakTrace=true to "
                            + "capture the open call site.");
                }
            }
            allocations.clear();
            closedExplicitly = true;
        }
    }
}
