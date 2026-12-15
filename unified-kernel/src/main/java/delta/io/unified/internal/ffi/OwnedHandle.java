package delta.io.unified.internal.ffi;

import com.google.common.annotations.VisibleForTesting;

import java.lang.ref.Cleaner;
import java.lang.ref.Reference;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Owns one native pointer until the pointer is explicitly destroyed or its ownership is
 * transferred.
 *
 * <p>A shared borrow from {@link #borrow} retains ownership and may overlap other shared borrows.
 * An exclusive borrow from {@link #borrowExclusive} also retains ownership, but requires that no
 * other shared or exclusive borrow is active. Consumption and replacement use the same exclusive
 * access before changing ownership. Conflicting exclusive access fails immediately rather than
 * waiting.
 *
 * <p>Lifecycle transitions and borrow bookkeeping use {@code synchronized (state)}. Native calls
 * and callback operations run outside that monitor, so "exclusive" describes pointer access
 * rather than ownership of the monitor.
 *
 * <p>Closing prevents new borrows immediately. The call that closes an idle handle destroys its
 * pointer before returning. Closing with an active shared or exclusive borrow is a logged
 * lifecycle violation. The final borrower then destroys any pointer still owned by this handle;
 * a consuming operation may instead transfer it.
 *
 * <p>Consumption is different from closing. A Java or FFI failure before native entry leaves
 * ownership with this handle. Once a consuming native function is entered, native code owns the
 * input on both success and error. The callback must therefore return the raw native result
 * normally and defer any decoding that may throw; throwing after native entry violates the
 * callback contract. On normal callback return, this owner clears the consumed pointer without
 * invoking its destructor. The two-function {@link #replace(Function, Function)} overload performs
 * result decoding only after establishing that the downcall returned.
 *
 * <p>For a handle whose ownership is never transferred, exactly one explicit {@link #close()}
 * call is ideal. More than one call is tolerated: the first initiates cleanup and the rest are
 * safe no-ops. Zero calls is a soft lifecycle error. Cleaner logs it and attempts asynchronous,
 * nondeterministic cleanup as a last resort. A transferred handle instead requires no close
 * because transfer clears the pointer and synchronously unregisters Cleaner cleanup.
 *
 * <p>The {@link Cleaner} is a best-effort safeguard for an abandoned owned pointer, not part of
 * the normal lifecycle. Successful Cleaner cleanup logs a warning; cleanup failure is logged at
 * severe level. {@link Cleaner.Cleanable#clean()} is also the Cleanable API's only way to
 * unregister an action. Explicit destruction and transfer therefore clear the pointer first,
 * then call {@code clean()}; the cleanup action observes null and does not invoke the destructor.
 * Automatic cleanup is eligible only after this owner is unreachable. A dependent object that
 * needs the pointer beyond one borrow must retain this owner or own an independent handle.
 */
public final class OwnedHandle<P> implements AutoCloseable {

    private enum Lifecycle {
        /** Accepts operations; this owner remains responsible for the current pointer. */
        OWNED,

        /** Terminal after ownership transfer; the pointer is cleared without destruction. */
        TRANSFERRED,

        /** Close was requested; an owned pointer is destroyed when no active borrow remains. */
        CLOSED
    }

    private static final Logger LOG = Logger.getLogger(OwnedHandle.class.getName());
    private static final Cleaner CLEANER = Cleaner.create();

    /** Registers cleanup actions; injectable for registration-failure tests. */
    @FunctionalInterface
    public interface CleanerRegistrar {
        Cleaner.Cleanable register(Object owner, Runnable cleanup);
    }

    private final CleanupState<P> state;
    private final Cleaner.Cleanable cleanable;
    private Lifecycle lifecycle = Lifecycle.OWNED;
    private int activeBorrows;
    private boolean exclusiveBorrow;

    private OwnedHandle(P pointer, Consumer<P> destructor, String description) {
        this(pointer, destructor, description, CLEANER::register);
    }

    private OwnedHandle(
            P pointer,
            Consumer<P> destructor,
            String description,
            CleanerRegistrar registrar) {
        state = new CleanupState<>(
            Objects.requireNonNull(pointer, "pointer"),
            Objects.requireNonNull(destructor, "destructor"),
            Objects.requireNonNull(description, "description"));
        cleanable = Objects.requireNonNull(registrar, "registrar").register(this, state);
    }

    /**
     * Test-only construction with an injectable Cleaner registrar.
     *
     * <p>Unlike {@link #acquire}, registration failure leaves the pointer with the caller so a
     * test can retry construction with the same pointer.
     */
    @VisibleForTesting
    public static <P> OwnedHandle<P> adoptForTest(
            P pointer,
            Consumer<P> destructor,
            String description,
            CleanerRegistrar registrar) {
        return new OwnedHandle<>(pointer, destructor, description, registrar);
    }

    /**
     * Takes responsibility for {@code pointer} after validating all arguments.
     *
     * <p>Null-argument failure occurs before ownership transfer and does not invoke the destructor.
     * After validation, Cleaner-registration failure invokes {@code destructor} so the pointer
     * does not leak; destructor failure is suppressed onto the registration failure. Once
     * validation succeeds, callers must neither reacquire nor destroy the pointer.
     *
     * @throws NullPointerException if any argument is null
     * @throws RuntimeException if Cleaner registration fails
     * @throws Error if Cleaner registration fails
     */
    public static <P> OwnedHandle<P> acquire(
            P pointer, Consumer<P> destructor, String description) {
        return acquire(pointer, destructor, description, CLEANER::register);
    }

    /**
     * Test-only acquisition with injectable Cleaner registration. Unlike
     * {@link #adoptForTest}, registration failure invokes {@code destructor}, matching
     * {@link #acquire}.
     */
    @VisibleForTesting
    public static <P> OwnedHandle<P> acquireForTest(
            P pointer,
            Consumer<P> destructor,
            String description,
            CleanerRegistrar registrar) {
        return acquire(pointer, destructor, description, registrar);
    }

    private static <P> OwnedHandle<P> acquire(
            P pointer,
            Consumer<P> destructor,
            String description,
            CleanerRegistrar registrar) {
        Objects.requireNonNull(pointer, "pointer");
        Objects.requireNonNull(destructor, "destructor");
        Objects.requireNonNull(description, "description");
        Objects.requireNonNull(registrar, "registrar");
        try {
            return new OwnedHandle<>(pointer, destructor, description, registrar);
        } catch (Throwable acquisitionFailure) {
            try {
                destructor.accept(pointer);
            } catch (Throwable cleanupFailure) {
                acquisitionFailure.addSuppressed(cleanupFailure);
            }
            throw acquisitionFailure;
        }
    }

    /** Returns whether this handle still owns a pointer. */
    public boolean ownsPointer() {
        synchronized (state) {
            return lifecycle == Lifecycle.OWNED && state.pointer.get() != null;
        }
    }

    /**
     * Acquires a shared borrow while holding the lifecycle monitor.
     *
     * <p>Checking availability and incrementing {@code activeBorrows} in one critical section
     * prevents close from claiming the pointer between those operations.
     */
    private P acquireBorrow(String operation) {
        synchronized (state) {
            if (lifecycle != Lifecycle.OWNED) {
                throw unavailable(operation);
            }
            if (exclusiveBorrow) {
                throw busy(operation, "an exclusive operation is active");
            }
            P pointer = state.pointer.get();
            if (pointer == null) {
                throw unavailable(operation);
            }
            activeBorrows++;
            return pointer;
        }
    }

    private P acquireExclusiveBorrow(String operation) {
        synchronized (state) {
            if (lifecycle != Lifecycle.OWNED) {
                throw unavailable(operation);
            }
            if (activeBorrows != 0) {
                throw busy(operation, "the handle is borrowed");
            }
            P pointer = state.pointer.get();
            if (pointer == null) {
                throw unavailable(operation);
            }
            activeBorrows = 1;
            exclusiveBorrow = true;
            return pointer;
        }
    }

    private void releaseBorrow() {
        boolean destroy;
        synchronized (state) {
            activeBorrows--;
            exclusiveBorrow = false;
            destroy = activeBorrows == 0 && lifecycle == Lifecycle.CLOSED;
        }
        if (destroy) {
            destroyExplicitly();
        }
    }

    /**
     * Runs {@code operation} with a shared borrow of the owned pointer.
     *
     * <p>Shared borrows may overlap each other. While any shared borrow is active, attempts to
     * borrow exclusively, consume, or replace fail immediately. A close request during the
     * operation causes new borrow attempts to fail; the final borrower destroys any pointer still
     * owned. The callback must not use an escaped pointer for native access after it returns.
     *
     * <p>The reachability fence prevents Cleaner from reclaiming this owner after the JVM's last
     * apparent Java use but before the operation returns.
     *
     * <p>If deferred destruction fails after the callback succeeds, that failure replaces the
     * callback result. If the callback also failed, the cleanup failure is suppressed onto it.
     * With overlapping shared borrows, only the final returning borrower performs cleanup.
     *
     * @throws NullPointerException if {@code operation} is null
     * @throws IllegalStateException if the handle is closed, transferred, or exclusively borrowed
     */
    public <R> R borrow(Function<P, R> operation) {
        Objects.requireNonNull(operation, "operation");
        return runBorrow(acquireBorrow("borrow"), operation);
    }

    /**
     * Runs {@code operation} with a shared borrow of the owned pointer.
     *
     * <p>This is the void-returning counterpart to {@link #borrow(Function)} and has the same
     * lifecycle and concurrency semantics.
     */
    public void borrowVoid(Consumer<P> operation) {
        Objects.requireNonNull(operation, "operation");
        borrow(pointer -> {
            operation.accept(pointer);
            return null;
        });
    }

    /**
     * Runs {@code operation} as the only active borrow without transferring ownership.
     *
     * <p>Use this for native calls that mutate the pointee without consuming it. Competing shared,
     * exclusive, consuming, or replacement access fails immediately rather than waiting. Unlike
     * {@link #consume} and {@link #replace(Function, Function)}, this method retains ownership
     * after a successful callback. The callback runs without holding the lifecycle monitor and
     * must not use an escaped pointer for later native access.
     *
     * <p>A close request while the operation is active, including from the callback itself, is a
     * lifecycle violation. The safety fallback prevents new access and resolves cleanup when the
     * operation returns. Cleanup failures follow the same propagation rules as {@link #borrow}.
     *
     * @throws NullPointerException if {@code operation} is null
     * @throws IllegalStateException if the handle is unavailable or another borrow is active
     */
    public <R> R borrowExclusive(Function<P, R> operation) {
        Objects.requireNonNull(operation, "operation");
        return runBorrow(acquireExclusiveBorrow("exclusive borrow"), operation);
    }

    /**
     * Runs {@code operation} as the only active borrow without transferring ownership.
     *
     * <p>This is the void-returning counterpart to {@link #borrowExclusive(Function)} and has the
     * same lifecycle and concurrency semantics.
     */
    public void borrowExclusiveVoid(Consumer<P> operation) {
        Objects.requireNonNull(operation, "operation");
        borrowExclusive(pointer -> {
            operation.accept(pointer);
            return null;
        });
    }

    /**
     * Runs a previously acquired borrow and releases it on every exit path.
     *
     * <p>If the operation and deferred destruction both fail, the operation failure remains
     * primary and the cleanup failure is suppressed onto it.
     */
    private <R> R runBorrow(P pointer, Function<P, R> operation) {
        Throwable operationFailure = null;
        try {
            return operation.apply(pointer);
        } catch (Throwable failure) {
            operationFailure = failure;
            throw failure;
        } finally {
            try {
                releaseBorrow(operationFailure);
            } finally {
                Reference.reachabilityFence(this);
            }
        }
    }

    /**
     * Runs an ownership-changing operation with an exclusive borrow. Acquisition failure leaves
     * the handle unchanged.
     */
    private <R> R withExclusiveBorrow(String description, Function<P, R> operation) {
        Objects.requireNonNull(operation, "operation");
        return runBorrow(acquireExclusiveBorrow(description), operation);
    }

    /**
     * Invokes one consuming downcall and relinquishes ownership after it returns normally.
     *
     * <p>The downcall runs with an exclusive borrow. Any competing pointer operation fails
     * immediately rather than waiting.
     *
     * @throws NullPointerException if {@code operation} is null
     * @throws IllegalStateException if the handle is unavailable or another borrow is active
     */
    public <R> R consume(Function<P, R> operation) {
        Objects.requireNonNull(operation, "operation");
        return withExclusiveBorrow("consume", pointer -> {
            R result = operation.apply(pointer);
            markTransferredDuringBorrow();
            return result;
        });
    }

    /**
     * Invokes one void-returning consuming downcall and relinquishes ownership after it returns
     * normally.
     *
     * <p>This is the void-returning counterpart to {@link #consume(Function)} and has the same
     * ownership-transfer semantics.
     */
    public void consumeVoid(Consumer<P> operation) {
        Objects.requireNonNull(operation, "operation");
        consume(pointer -> {
            operation.accept(pointer);
            return null;
        });
    }

    /**
     * Invokes a consuming downcall and replaces its input with another pointer of the same kind.
     *
     * <p>The downcall, replacement decoding, and pointer swap share one exclusive borrow. Any
     * competing pointer operation fails immediately rather than waiting.
     *
     * <p>{@code decodeReplacement} must release all result-owned resources before throwing or
     * returning null. Either failure makes this handle terminal because the input was already
     * consumed and no replacement was installed.
     *
     * <p>If close is requested before the replacement swap, {@code replace} throws and the final
     * borrow release destroys the replacement. If close occurs after the swap, {@code replace}
     * may return normally after the final release destroys it. A destructor failure is propagated
     * in the latter case and suppressed onto the publication failure in the former.
     *
     * @throws IllegalStateException if the handle is unavailable or another borrow is active
     * @throws NullPointerException if either function or the decoded replacement is null
     */
    public <R> void replace(
            Function<P, R> downcall, Function<R, P> decodeReplacement) {
        Objects.requireNonNull(downcall, "downcall");
        Objects.requireNonNull(decodeReplacement, "decodeReplacement");
        withExclusiveBorrow("replace", pointer -> {
            R rawResult = downcall.apply(pointer);

            P replacement;
            try {
                replacement = Objects.requireNonNull(
                    decodeReplacement.apply(rawResult), "replacement pointer");
            } catch (Throwable failure) {
                try {
                    disarmConsumedPointerDuringBorrow(pointer);
                } catch (Throwable terminalFailure) {
                    failure.addSuppressed(terminalFailure);
                }
                throw failure;
            }

            // The exclusive borrow prevents any other operation from changing the pointer.
            if (swapConsumedPointerForReplacementDuringBorrow(replacement)) {
                throw unavailable("publish replacement");
            }
            return null;
        });
    }

    /**
     * Invokes a consuming downcall that directly returns its replacement pointer.
     */
    public void replace(Function<P, P> downcall) {
        replace(downcall, Function.identity());
    }

    /**
     * Invokes one downcall that consumes this handle and {@code other}.
     *
     * <p>Both handles are exclusively borrowed. This handle is acquired before {@code other}, and
     * callback arguments follow that order. Conflicting crossed acquisitions fail immediately
     * rather than waiting and deadlocking.
     *
     * <p>Acquired borrows are released in reverse order, so any deferred cleanup failure from
     * {@code other} is observed before one from this handle. A close request may still destroy a
     * pointer during release. After normal return, transfer bookkeeping occurs in acquisition
     * order.
     *
     * @throws NullPointerException if {@code other} or {@code operation} is null
     * @throws IllegalArgumentException if {@code other} is this handle
     * @throws IllegalStateException if either handle is unavailable or already borrowed
     */
    public <Q, R> R consumeWith(
            OwnedHandle<Q> other, BiFunction<P, Q, R> operation) {
        Objects.requireNonNull(other, "other");
        Objects.requireNonNull(operation, "operation");
        if ((Object) this == other) {
            throw new IllegalArgumentException("cannot consume the same native handle twice");
        }
        return withExclusiveBorrow("consume", firstPointer ->
            other.withExclusiveBorrow("consume", secondPointer -> {
                R result = operation.apply(firstPointer, secondPointer);
                markTransferredDuringBorrow();
                other.markTransferredDuringBorrow();
                return result;
            }));
    }

    /**
     * Releases a borrow without allowing cleanup failure to hide an operation failure.
     */
    private void releaseBorrow(Throwable operationFailure) {
        try {
            releaseBorrow();
        } catch (Throwable cleanupFailure) {
            if (operationFailure == null) {
                throw cleanupFailure;
            }
            operationFailure.addSuppressed(cleanupFailure);
        }
    }

    /**
     * Disarms this owner after a consuming downcall returns normally.
     *
     * <p>Calling {@link #close()} during this exclusive borrow violates the lifecycle contract,
     * but another thread holding a reference to this owner can still do so. The safety fallback
     * marks the lifecycle {@code CLOSED} without destroying the borrowed pointer. Successful
     * transfer then wins the cleanup race: the pointer is cleared without destruction and the
     * lifecycle becomes {@code TRANSFERRED}. {@link #disarmCleaner()} then invokes the registered
     * cleanup action once with a null pointer so Cleaner cannot invoke it later.
     */
    private void markTransferredDuringBorrow() {
        synchronized (state) {
            if (lifecycle == Lifecycle.TRANSFERRED
                    || activeBorrows != 1 || !exclusiveBorrow) {
                throw unavailable("complete ownership transfer");
            }
            if (state.pointer.getAndSet(null) == null) {
                throw unavailable("complete ownership transfer");
            }
            lifecycle = Lifecycle.TRANSFERRED;
        }
        disarmCleaner();
    }

    /**
     * Disarms a consumed pointer when decoding does not produce a usable replacement.
     *
     * <p>If close already won, the lifecycle remains {@code CLOSED}; otherwise it becomes {@code
     * TRANSFERRED}. In either case there is no pointer left for Cleaner to destroy, so {@link
     * #disarmCleaner()} only unregisters the cleanup action.
     */
    private void disarmConsumedPointerDuringBorrow(P consumedPointer) {
        synchronized (state) {
            requireExclusiveTransferState("fail replacement");
            if (!state.pointer.compareAndSet(consumedPointer, null)) {
                throw unavailable("fail replacement");
            }
            if (lifecycle == Lifecycle.OWNED) {
                lifecycle = Lifecycle.TRANSFERRED;
            }
        }
        disarmCleaner();
    }

    /**
     * Swaps the consumed pointer for its replacement. Returns {@code true} if close was requested,
     * causing the final exclusive-borrow release to destroy the replacement.
     */
    private boolean swapConsumedPointerForReplacementDuringBorrow(P replacement) {
        synchronized (state) {
            requireExclusiveTransferState("publish replacement");
            state.pointer.set(replacement);
            return lifecycle == Lifecycle.CLOSED;
        }
    }

    private void requireExclusiveTransferState(String operation) {
        if (lifecycle == Lifecycle.TRANSFERRED
                || activeBorrows != 1 || !exclusiveBorrow) {
            throw unavailable(operation);
        }
    }

    /**
     * Prevents new access and destroys an owned pointer.
     *
     * <p>For a handle whose ownership is never transferred, exactly one call should initiate
     * close. Repeated calls are safe no-ops. If no call occurs, Cleaner logs a soft lifecycle
     * error and provides best-effort asynchronous cleanup.
     *
     * <p>If no borrow is active, destruction is attempted synchronously before this method
     * returns. If a shared or exclusive borrow is active, this method returns after marking the
     * handle closed; the final borrower resolves cleanup, destroying only a pointer still owned
     * by this handle. This fallback prevents use-after-free, but requesting close during an
     * operation, including reentrantly, is logged as a lifecycle violation because cleanup was
     * not deterministic. Closing a transferred or already closed handle is a no-op.
     *
     * <p>The pointer is cleared before its destructor is invoked. Consequently, a destructor
     * failure is propagated to the caller that performs cleanup but is never retried by a later
     * close or by the Cleaner. When deferred destruction and the borrowed operation both fail, the
     * cleanup failure is suppressed onto the operation failure.
     *
     * <p>A concurrent call that observes {@code CLOSED} returns immediately because cleanup
     * responsibility has already been claimed.
     *
     * @throws RuntimeException if synchronous destruction fails
     * @throws Error if synchronous destruction fails
     */
    @Override
    public void close() {
        boolean destroy;
        boolean deferredDestroy;
        synchronized (state) {
            Lifecycle current = lifecycle;
            if (current == Lifecycle.CLOSED || current == Lifecycle.TRANSFERRED) {
                return;
            }
            lifecycle = Lifecycle.CLOSED;
            destroy = activeBorrows == 0;
            deferredDestroy = !destroy;
        }
        if (deferredDestroy) {
            LOG.warning(state.description + " was closed during an active borrow; "
                + "native cleanup was deferred");
        }
        if (destroy) {
            destroyExplicitly();
        }
    }

    /**
     * Claims the pointer before destruction so explicit and Cleaner cleanup cannot both destroy
     * it.
     */
    private void destroyExplicitly() {
        P pointer = state.pointer.getAndSet(null);
        try {
            if (pointer != null) {
                state.destructor.accept(pointer);
            }
        } finally {
            // Unregister even if explicit destruction throws. Re-running a possibly partial
            // native destructor later on the Cleaner thread would risk a double free.
            disarmCleaner();
        }
    }

    /**
     * Unregisters Cleaner cleanup after another path has claimed the pointer.
     *
     * <p>{@link Cleaner.Cleanable} has no unregister-only operation. Its {@code clean()} method
     * invokes the registered action once while unregistering it. Every caller clears the atomic
     * pointer first, so {@link CleanupState#run()} observes null and does not call the destructor.
     */
    private void disarmCleaner() {
        if (state.pointer.get() != null) {
            throw new IllegalStateException(
                state.description + " cannot disarm Cleaner while its pointer is still owned");
        }
        cleanable.clean();
    }

    private IllegalStateException unavailable(String operation) {
        String reason;
        if (lifecycle == Lifecycle.CLOSED) {
            reason = "it is closed";
        } else if (lifecycle == Lifecycle.TRANSFERRED) {
            reason = "ownership was transferred";
        } else {
            reason = "its pointer is unavailable";
        }
        return new IllegalStateException(
            state.description + " is unavailable for " + operation
                + " because " + reason);
    }

    private IllegalStateException busy(String operation, String reason) {
        return new IllegalStateException(
            state.description + " cannot be used for " + operation + " because " + reason);
    }

    /**
     * Cleanup state that does not retain the registered {@link OwnedHandle}.
     *
     * <p>{@link #run()} may be invoked automatically by Cleaner for an abandoned owner or
     * synchronously through {@link Cleaner.Cleanable#clean()} after explicit destruction or
     * transfer. The atomic pointer claim ensures only one cleanup path can invoke the destructor.
     */
    private static final class CleanupState<P> implements Runnable {
        private final AtomicReference<P> pointer;
        private final Consumer<P> destructor;
        private final String description;

        private CleanupState(
                P pointer, Consumer<P> destructor, String description) {
            this.pointer = new AtomicReference<>(pointer);
            this.destructor = destructor;
            this.description = description;
        }

        /** Destroys an abandoned pointer and logs cleanup failures. */
        @Override
        public synchronized void run() {
            P leaked = pointer.getAndSet(null);
            if (leaked == null) {
                return;
            }
            try {
                destructor.accept(leaked);
                LOG.warning(description + " was not closed; released implicitly by Cleaner");
            } catch (Throwable cleanupFailure) {
                LOG.log(Level.SEVERE,
                    description + " was not closed and Cleaner release failed", cleanupFailure);
            }
        }
    }
}
