package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.PlanExecutorImpl;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.OwnedHandle;

import delta.io.unified.engine.Engine;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.lang.ref.Reference;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;


import delta.io.unified.exceptions.MemoryCleanupException;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.engine.PlanExecutor;

/**
 * FFI-backed {@link Engine} whose kernel-side is a Rust {@code PlanBasedEngine}.
 *
 * It is built from a {@link PlanExecutor} via {@link #create} (with a fallback) or
 * {@link #createWithoutFallback}.
 */
public final class PlanBasedEngineImpl implements EngineImpl, Engine {

    private final AtomicBoolean closed = new AtomicBoolean(false);

    // The kernel's {@code Handle<SharedExternEngine>} for this engine
    private final OwnedHandle<Pointer> engineHandle;
    /** Fallback engine the kernel delegates unimplemented operations to; null when none. */
    private final EngineImpl fallback;

    // The executor itself is unused, but we must hold a reference to keep it alive since the
    // kernel may still invoke its execute_op callback.
    @SuppressWarnings("unused")
    private final PlanExecutorImpl executor;

    // Error callback that the kernel captures when constructing the engine. Must be kept alive
    // until the engine itself is closed.
    private final ErrorCallback errorCb;

    private PlanBasedEngineImpl(
            OwnedHandle<Pointer> engineHandle,
            ErrorCallback errorCb,
            PlanExecutorImpl executor,
            EngineImpl fallback) {
        this.engineHandle = Objects.requireNonNull(engineHandle, "engineHandle");
        this.errorCb = Objects.requireNonNull(errorCb, "errorCb");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.fallback = fallback;
    }

    /**
     * Build a plan-based engine with no fallback engine.
     *
     * <p>Operations the plan-execution path does not implement return an unsupported error rather
     * than being delegated. Use this when a fallback cannot be built: it resolves the table path
     * itself, which fails for a path only the caller's filesystem can resolve.
     */
    public static PlanBasedEngineImpl createWithoutFallback(PlanExecutor planExecutor) {
        Objects.requireNonNull(planExecutor, "planExecutor");

        Runtime runtime = FfiRuntime.runtime();
        DeltaKernelLib lib = FfiRuntime.lib();

        FfiScope errorScope = FfiScope.shared();
        ErrorCallback errorCb;
        try {
            errorCb = new ErrorCallback(errorScope, runtime);
        } catch (RuntimeException | Error failure) {
            ResourceCleanup.closeSuppressing(errorScope, failure);
            throw failure;
        }
        PlanExecutorImpl executor = null;
        Pointer engineHandle = null;
        boolean engineOwnershipTransferred = false;
        try {
            executor = new PlanExecutorImpl(planExecutor);

            // The kernel consumes the executor on every downcall result.
            engineHandle = executor.consumeHandle(executorHandle ->
                lib.kernel_get_plan_based_engine(
                    executorHandle, /* has_fallback */ 0, /* fallback */ null,
                    errorCb.allocators()));
            if (engineHandle == null) {
                throw errorCb.toException("get_plan_based_engine");
            }
            engineOwnershipTransferred = true;
            PlanExecutorImpl capturedExecutor = executor;
            OwnedHandle<Pointer> owner = OwnedHandle.acquire(
                engineHandle,
                pointer -> closeEngine(pointer, null, errorCb, capturedExecutor),
                "kernel plan-based-engine handle");
            return ResourceCleanup.wrapOwned(owner, () ->
                new PlanBasedEngineImpl(owner, errorCb, capturedExecutor, null));
        } catch (Throwable t) {
            if (!engineOwnershipTransferred) {
                cleanupFailedConstruction(t, lib, engineHandle, executor, null, errorCb);
            }
            throw t;
        }
    }

    /**
     * Release the resources a failed construction owns, attaching any cleanup failure to {@code t}
     * so it does not mask the root cause.
     *
     * <p>When {@code engineHandle} is non-null the kernel already owns (and will drop) the
     * executor, so the kernel engine is freed instead of closing the executor -- closing it would
     * double-free the handle the kernel consumed. Otherwise the executor is closed (a no-op once
     * the kernel consumed it, i.e. after the downcall). The {@code fallback}, when present, and the
     * error callback are then closed.
     */
    private static void cleanupFailedConstruction(
            Throwable t,
            DeltaKernelLib lib,
            Pointer engineHandle,
            PlanExecutorImpl executor,
            EngineImpl fallback,
            ErrorCallback errorCb) {
        if (engineHandle != null) {
            try {
                lib.free_engine(engineHandle);
            } catch (Throwable cleanupFailure) {
                t.addSuppressed(cleanupFailure);
            }
        } else if (executor != null) {
            try {
                executor.close();
            } catch (Throwable cleanupFailure) {
                t.addSuppressed(cleanupFailure);
            }
        }
        if (fallback != null) {
            try {
                fallback.close();
            } catch (Throwable cleanupFailure) {
                t.addSuppressed(cleanupFailure);
            }
        }
        try {
            errorCb.close();
        } catch (Throwable cleanupFailure) {
            t.addSuppressed(cleanupFailure);
        }
    }

    /**
     * Build a plan-based engine bound to {@code tablePath}. Materializes the fallback (binding it
     * to {@code tablePath}).
     *
     * Takes ownership of {@code fallback}. Once called, the caller must not close
     * {@code fallback} itself. In the case of failure, this method will ensure that
     * {@code fallback} is closed appropriately.
     */
    public static PlanBasedEngineImpl create(
            PlanExecutor planExecutor, EngineImpl fallback, String tablePath) {
        Objects.requireNonNull(planExecutor, "planExecutor");
        Objects.requireNonNull(fallback, "fallback");
        Objects.requireNonNull(tablePath, "tablePath");

        Runtime runtime = FfiRuntime.runtime();
        DeltaKernelLib lib = FfiRuntime.lib();

        // Shared, not confined: the kernel captures this callback and may invoke it from any thread
        // that later makes a failing engine-scoped call.
        FfiScope errorScope = FfiScope.shared();
        ErrorCallback errorCb;
        try {
            errorCb = new ErrorCallback(errorScope, runtime);
        } catch (RuntimeException | Error failure) {
            ResourceCleanup.closeSuppressing(fallback, failure);
            ResourceCleanup.closeSuppressing(errorScope, failure);
            throw failure;
        }
        PlanExecutorImpl executor = null;
        Pointer engineHandle = null;
        boolean engineOwnershipTransferred = false;
        try {
            executor = new PlanExecutorImpl(planExecutor);

            // The kernel consumes the executor on every downcall result.
            PlanExecutorImpl capturedExecutor = executor;
            engineHandle = fallback.withMaterializedHandle(
                tablePath, fallbackHandle ->
                capturedExecutor.consumeHandle(executorHandle ->
                    lib.kernel_get_plan_based_engine(
                        executorHandle, /* has_fallback */ 1, fallbackHandle,
                        errorCb.allocators())));
            if (engineHandle == null) {
                throw errorCb.toException("get_plan_based_engine");
            }

            engineOwnershipTransferred = true;
            OwnedHandle<Pointer> owner = OwnedHandle.acquire(
                engineHandle,
                pointer -> closeEngine(pointer, fallback, errorCb, capturedExecutor),
                "kernel plan-based-engine handle");
            return ResourceCleanup.wrapOwned(owner, () ->
                new PlanBasedEngineImpl(owner, errorCb, capturedExecutor, fallback));
        } catch (Throwable t) {
            if (!engineOwnershipTransferred) {
                cleanupFailedConstruction(t, lib, engineHandle, executor, fallback, errorCb);
            }
            throw t;
        }
    }

    @Override
    public <R> R withMaterializedHandle(
            String tablePath, Function<Pointer, R> operation) {
        return withHandle(operation);
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        if (closed.get()) {
            throw new IllegalStateException("Engine is closed");
        }
        return engineHandle.borrow(operation);
    }

    @Override
    public Optional<RustException> lastEngineError(String operation) {
        return errorCb != null && errorCb.hadError()
            ? Optional.of(errorCb.toException(operation))
            : Optional.empty();
    }

    @Override
    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }

        try {
            engineHandle.close();
        } catch (Throwable t) {
            throw new MemoryCleanupException("PlanBasedEngineImpl close failed", t);
        }
    }

    private static void closeEngine(
            Pointer engine, EngineImpl fallback, ErrorCallback errorCb,
            PlanExecutorImpl executor) {
        Throwable failure = null;
        try {
            FfiRuntime.lib().free_engine(engine);
        } catch (Throwable t) {
            failure = t;
        }
        try {
            if (fallback != null) {
                fallback.close();
            }
        } catch (Throwable t) {
            if (failure == null) {
                failure = t;
            } else {
                failure.addSuppressed(t);
            }
        }
        try {
            errorCb.close();
        } catch (Throwable t) {
            if (failure == null) {
                failure = t;
            } else {
                failure.addSuppressed(t);
            }
        }
        Reference.reachabilityFence(executor);
        if (failure != null) {
            throw new MemoryCleanupException("PlanBasedEngineImpl close failed", failure);
        }
    }
}
