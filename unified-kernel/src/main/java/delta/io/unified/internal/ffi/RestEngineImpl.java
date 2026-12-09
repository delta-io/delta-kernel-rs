package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.OwnedHandle;

import delta.io.unified.engine.RestEndpointConfig;
import delta.io.unified.engine.RestEngineConfig;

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
 * REST object-store engine built through the kernel engine-builder FFI:
 * {@code get_engine_builder(base_url)} -> {@code builder_with_option(...)} ->
 * {@code builder_with_rest_object_store(endpoint_config, ...)} -> {@code builder_build}.
 *
 * <p>{@link RestEndpointConfig} is written as a {@code CRestEndpointConfig} struct.
 * {@link RestEngineConfig#options()} supplies {@code REST_BUILDER_OPTION_*} entries.
 * The constructor builds the kernel engine immediately, and
 * {@link #withMaterializedHandle(String, Function)} borrows it for every table path because the
 * engine is bound to {@code base_url}.
 *
 * <p>Implements {@link EngineImpl} so FFI call sites can borrow the materialized engine handle.
 */
public final class RestEngineImpl implements EngineImpl {

    private final AtomicBoolean closed = new AtomicBoolean(false);

    /** Kernel REST engine handle, materialized in the constructor. */
    private final OwnedHandle<Pointer> engineHandle;

    /**
     * Scope holding the {@link ErrorCallback}'s connector error allocations. Must
     * outlive {@link #engineHandle}: {@code get_engine_builder} copies the callback's
     * allocator table (context and both function pointers) and may invoke either allocator from
     * any later failing FFI call.
     */
    private final FfiScope persistentScope;

    /** Strong reference keeping the FFI error upcall stub reachable for the engine's life. */
    @SuppressWarnings("unused")
    private final ErrorCallback persistentErrorCb;

    public RestEngineImpl(
            String baseUrl, RestEndpointConfig endpoint, Map<String, String> options) {
        Objects.requireNonNull(baseUrl, "baseUrl");
        Objects.requireNonNull(endpoint, "endpoint");
        Objects.requireNonNull(options, "options");

        Runtime runtime = FfiRuntime.runtime();
        DeltaKernelLib lib = FfiRuntime.lib();

        FfiScope persistent = FfiScope.shared();
        ErrorCallback persistentCb;
        Pointer handle;
        boolean success = false;
        try {
            persistentCb = new ErrorCallback(persistent, runtime);
            try (FfiScope local = FfiScope.confined()) {
                ScopedPointer urlPtr = (ScopedPointer) local.allocUtf8(baseUrl);
                List<ScopedPointer> optionKeys = new ArrayList<>(options.size());
                List<ScopedPointer> optionValues = new ArrayList<>(options.size());
                for (Map.Entry<String, String> entry : options.entrySet()) {
                    optionKeys.add(local.allocUtf8(entry.getKey()));
                    optionValues.add(local.allocUtf8OrEmpty(entry.getValue()));
                }
                ScopedPointer cfg = createEndpointConfig(local, endpoint);

                ExternResultHandleMutableFfiEngineBuilder builderRes =
                    new ExternResultHandleMutableFfiEngineBuilder(runtime);
                lib.kernel_get_engine_builder(
                    urlPtr.pointer(), urlPtr.size(), persistentCb.allocators(), builderRes);
                Pointer builderPointer =
                    KernelErrors.unwrap("get_engine_builder", builderRes, persistentCb);
                try (OwnedHandle<Pointer> builderHandle = OwnedHandle.acquire(
                        builderPointer, lib::free_engine_builder,
                        "kernel REST engine-builder handle")) {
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
                    ExternResultHandleMutableFfiEngineBuilder restRes =
                        new ExternResultHandleMutableFfiEngineBuilder(runtime);
                    // Static auth comes from the header.* options above.
                    builderHandle.replace(
                        builder -> {
                            lib.kernel_set_builder_rest_object_store(
                                builder, cfg.pointer(), null, null, restRes);
                            return restRes;
                        },
                        raw -> KernelErrors.unwrap(
                            "builder_with_rest_object_store", raw, persistentCb));

                    ExternResultHandleSharedExternEngine engineRes =
                        new ExternResultHandleSharedExternEngine(runtime);
                    builderHandle.consumeVoid(builder ->
                        lib.kernel_engine_builder_build(builder, engineRes));
                    handle = KernelErrors.unwrap(
                        "engine_builder_build", engineRes, persistentCb);
                }
            }
            success = true;
        } finally {
            if (!success) {
                persistent.close();
            }
        }
        this.engineHandle = OwnedHandle.acquire(
            handle, pointer -> closeEngine(pointer, persistent, persistentCb),
            "kernel REST-engine handle");
        this.persistentScope = persistent;
        this.persistentErrorCb = persistentCb;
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
        return persistentErrorCb.hadError()
            ? Optional.of(persistentErrorCb.toException(operation))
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
            throw new MemoryCleanupException("RestEngineImpl close failed", t);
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
            throw new MemoryCleanupException("RestEngineImpl close failed", failure);
        }
    }

    /**
     * Create a {@code CRestEndpointConfig} in {@code scope}: thirteen
     * contiguous {@code KernelStringSlice} values, in the kernel's field order. The
     * kernel copies the strings during {@code builder_with_rest_object_store}, so the
     * struct and backing string buffers only need to live across that call.
     */
    private static ScopedPointer createEndpointConfig(
            FfiScope scope, RestEndpointConfig e) {
        String[] fields = {
            e.filesPrefix(),
            e.directoriesPrefix(),
            e.pageTokenParam(),
            e.startFromParam(),
            e.recursiveParam(),
            e.overwriteParam(),
            e.contentsField(),
            e.nextPageTokenField(),
            e.entryPathField(),
            e.entrySizeField(),
            e.entryIsDirectoryField(),
            e.entryLastModifiedField(),
            e.entryStripPrefix() == null ? "" : e.entryStripPrefix(),
        };
        return scope.allocStringSlices(List.of(fields));
    }

}
