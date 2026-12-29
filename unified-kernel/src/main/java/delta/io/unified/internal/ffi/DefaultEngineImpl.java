package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.OwnedHandle;




import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.lang.ref.Reference;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import delta.io.unified.exceptions.MemoryCleanupException;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleMutableFfiEngineBuilder;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedExternEngine;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;



/**
 * Default engine and its lazy initialization helper.
 * Inputs are kernel URL strings; host path normalization belongs to the caller.
 */
public final class DefaultEngineImpl implements EngineImpl {

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final Optional<MultithreadedExecutorConfig> multithreadedExecutorConfig;

    /**
     * Options staged via {@link #putOption(String, String)} before the kernel
     * engine is materialized. Insertion-ordered so the kernel sees options in
     * the order callers staged them; that matches how downstream cloud/FS
     * config layers typically resolve overrides.
     */
    private final Map<String, String> options = new LinkedHashMap<>();

    /**
     * Kernel engine handle, lazy-materialized by
     * {@link #withMaterializedHandle(String, Function)}. The
     * kernel binds the engine to the {@code tablePath} of the first call;
     * subsequent calls (regardless of {@code tablePath}) return the same
     * handle.
     */
    private volatile OwnedHandle<Pointer> engineHandle;

    /**
     * Strong reference to the persistent error callback. Also read by
     * {@link #lastEngineError(String)} for kernel calls with no per-call allocator.
     * Captured error lookup is thread-safe across callers; each must consume on its own thread.
     * FFI buffer access and close follow the contract in {@link ErrorCallback}.
     */
    private volatile ErrorCallback persistentErrorCb;

    /** Creates an engine using Kernel's default background executor. */
    public DefaultEngineImpl() {
        multithreadedExecutorConfig = Optional.empty();
    }

    /** Selects a multithreaded executor with the supplied optional limits. */
    public DefaultEngineImpl(MultithreadedExecutorConfig config) {
        multithreadedExecutorConfig = Optional.of(Objects.requireNonNull(config, "config"));
    }

    /**
     * Stage an option for the kernel engine builder. Must be called before
     * {@link #withMaterializedHandle(String, Function)} materializes the kernel engine; once
     * materialized, additional {@code putOption} calls throw.
     *
     * <p>Public so engine construction helpers can stage options without exposing the handle.
     *
     * <p>{@code synchronized} on the same monitor as engine materialization
     * so the {@code engineHandle != null} guard cannot race with concurrent
     * materialization (a concurrent {@code putOption} could otherwise read
     * a {@code null} engineHandle, the racing {@code handle} could
     * materialize, and the option write would land too late) and so two
     * concurrent {@code putOption} calls cannot corrupt the
     * {@link LinkedHashMap}.
     */
    public synchronized void putOption(String key, String value) {
        if (engineHandle != null) {
            throw new IllegalStateException(
                "Cannot set option '" + key + "' after the engine has been materialized; "
                    + "configure all options before the first FFI call.");
        }
        if (closed.get()) {
            throw new IllegalStateException("Engine is closed");
        }
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        if (key.isEmpty()) {
            throw new IllegalArgumentException("Engine option key must not be empty");
        }
        options.put(key, value);
    }

    /**
     * Lazy-materialize the kernel default engine for {@code tablePath},
     * applying all staged options. Idempotent: subsequent calls return the
     * same handle regardless of {@code tablePath}.
     *
     * <p>The first caller binds the engine to its {@code tablePath}. Other
     * callers must use the same path or get errors when their kernel calls
     * try to operate on a different table through this engine.
     */
    private synchronized OwnedHandle<Pointer> materializeHandle(
            String tablePath) {
        OwnedHandle<Pointer> existing = engineHandle;
        if (existing != null) return existing;
        if (closed.get()) throw new IllegalStateException("Engine is closed");

        Runtime runtime = FfiRuntime.runtime();
        DeltaKernelLib lib = FfiRuntime.lib();

        // The kernel copies both error allocators and their context into the engine. Use a
        // shared scope because later failing engine-scoped calls may come from any thread.
        FfiScope persistent = FfiScope.shared();
        boolean success = false;
        try {
            ErrorCallback persistentCb = new ErrorCallback(persistent, runtime);
            try (FfiScope localScope = FfiScope.confined()) {
                ScopedPointer pathPtr =
                    (ScopedPointer) localScope.allocUtf8(
                        tablePath);
                List<ScopedPointer> optionKeys = new ArrayList<>(options.size());
                List<ScopedPointer> optionValues = new ArrayList<>(options.size());
                for (Map.Entry<String, String> entry : options.entrySet()) {
                    optionKeys.add(localScope.allocUtf8(entry.getKey()));
                    optionValues.add(localScope.allocUtf8OrEmpty(entry.getValue()));
                }

                ExternResultHandleMutableFfiEngineBuilder builderRes =
                    new ExternResultHandleMutableFfiEngineBuilder(runtime);
                lib.kernel_get_engine_builder(
                    pathPtr.pointer(), pathPtr.size(),
                    persistentCb.allocators(), builderRes);
                Pointer builderPointer =
                    KernelErrors.unwrap("get_engine_builder", builderRes, persistentCb);
                Pointer materialized;
                try (OwnedHandle<Pointer> builderHandle = OwnedHandle.acquire(
                        builderPointer, lib::free_engine_builder,
                        "kernel engine-builder handle")) {
                    for (int i = 0; i < optionKeys.size(); i++) {
                        ScopedPointer kPtr = optionKeys.get(i);
                        ScopedPointer vPtr = optionValues.get(i);
                        ExternResultHandleMutableFfiEngineBuilder optionRes =
                            new ExternResultHandleMutableFfiEngineBuilder(runtime);
                        builderHandle.replace(
                            builder -> {
                                lib.kernel_set_builder_option(
                                    builder,
                                    kPtr.pointer(), kPtr.size(),
                                    vPtr.pointer(), vPtr.size(),
                                    optionRes);
                                return optionRes;
                            },
                            raw -> KernelErrors.unwrap(
                                "builder_with_option", raw, persistentCb));
                    }

                    if (multithreadedExecutorConfig.isPresent()) {
                        MultithreadedExecutorConfig config = multithreadedExecutorConfig.get();
                        // The C ABI maps zero limits to Rust None; keep that encoding here.
                        builderHandle.replace(builder ->
                            lib.builder_with_multithreaded_executor(
                                builder, config.workerThreads().orElse(0),
                                config.maxBlockingThreads().orElse(0)));
                    }

                    ExternResultHandleSharedExternEngine engineRes =
                        new ExternResultHandleSharedExternEngine(runtime);
                    builderHandle.consumeVoid(builder ->
                        lib.kernel_engine_builder_build(builder, engineRes));
                    materialized =
                        KernelErrors.unwrap("engine_builder_build", engineRes, persistentCb);
                }
                // From here, OwnedHandle owns both the engine and the callback scope it uses.
                // Mark the local scope as transferred before registration; OwnedHandle cleans
                // both resources if registration fails.
                success = true;
                engineHandle = OwnedHandle.acquire(
                    materialized, pointer -> closeEngine(pointer, persistent, persistentCb),
                    "kernel default-engine handle");
                this.persistentErrorCb = persistentCb;
                return engineHandle;
            }
        } finally {
            if (!success) {
                persistent.close();
            }
        }
    }

    @Override
    public <R> R withMaterializedHandle(
            String tablePath, Function<Pointer, R> operation) {
        return materializeHandle(tablePath).borrow(operation);
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        if (closed.get()) {
            throw new IllegalStateException("Engine is closed");
        }
        OwnedHandle<Pointer> materialized = engineHandle;
        if (materialized == null) {
            throw new IllegalStateException("Engine has not been materialized for a table path");
        }
        return materialized.borrow(operation);
    }

    @Override
    public Optional<RustException> lastEngineError(String operation) {
        ErrorCallback cb = persistentErrorCb;
        return (cb != null && cb.hadError())
            ? Optional.of(cb.toException(operation))
            : Optional.empty();
    }

    @Override
    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        Throwable failure = null;
        if (engineHandle != null) {
            try {
                engineHandle.close();
            } catch (Throwable t) {
                // A throw from free_engine signals a kernel-side teardown bug
                // (double-free, corrupted handle). Surface it rather than masking
                // a later non-deterministic native crash with no breadcrumb.
                failure = t;
            }
            engineHandle = null;
        }
        persistentErrorCb = null;
        if (failure != null) {
            throw new MemoryCleanupException("DefaultEngineImpl close failed", failure);
        }
    }

    private static void closeEngine(
            Pointer engine, FfiScope persistent, ErrorCallback persistentCb) {
        Throwable failure = null;
        try {
            FfiRuntime.lib().free_engine(engine);
        } catch (Throwable t) {
            failure = t;
        }
        try {
            persistent.close();
        } catch (Throwable t) {
            if (failure == null) {
                failure = t;
            } else {
                failure.addSuppressed(t);
            }
        }
        Reference.reachabilityFence(persistentCb);
        if (failure != null) {
            throw new MemoryCleanupException("DefaultEngineImpl close failed", failure);
        }
    }
}
