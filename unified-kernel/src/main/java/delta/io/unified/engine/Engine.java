package delta.io.unified.engine;

import java.util.Map;

/** A kernel-rs engine. Derived resources must be closed before the engine. */
public interface Engine extends AutoCloseable {
    /** Create a default engine, lazily initialized for the first table URL. */
    static Engine defaultEngine(Map<String, String> options) {
        var engine = new delta.io.unified.internal.ffi.DefaultEngineImpl();
        options.forEach(engine::putOption);
        return engine;
    }

    /** Returns whether this engine has been closed. */
    boolean isClosed();

    /** Creates an engine that delegates kernel execution plans to {@code executor}. */
    static Engine planBasedEngine(PlanExecutor executor) {
        return delta.io.unified.internal.ffi.PlanBasedEngineImpl.createWithoutFallback(executor);
    }

    /**
     * Creates an engine that uses {@code fallback} for operations the executor cannot handle.
     * This method takes ownership of {@code fallback}, even if construction fails.
     */
    static Engine planBasedEngine(PlanExecutor executor, Engine fallback, String tableUrl) {
        return delta.io.unified.internal.ffi.PlanBasedEngineImpl.create(
            executor, (delta.io.unified.internal.ffi.EngineImpl) fallback, tableUrl);
    }

    /**
     * Creates an engine backed by the configured REST object store.
     *
     * @param baseUrl the REST service base URL
     * @param endpoint the REST file API configuration
     * @param options REST builder options. {@code tls.allow_invalid_hostnames=true} accepts
     *     certificate hostname mismatches for test environments; certificate trust and validity
     *     checks remain enabled. Hostname verification is enabled by default. With rustls,
     *     verification uses webpki with system roots loaded when the client is built plus the
     *     configured CA certificate.
     * @return the REST engine, which the caller must close
     * @throws delta.io.unified.exceptions.RustKernelException if the configuration is invalid
     */
    static Engine restEngine(String baseUrl, RestEndpointConfig endpoint,
            Map<String, String> options) {
        return new delta.io.unified.internal.ffi.RestEngineImpl(baseUrl, endpoint, options);
    }

    /**
     * Creates an engine backed by a REST object store with typed transport settings.
     *
     * @param baseUrl the REST service base URL
     * @param endpoint the REST file API configuration
     * @param config transport, retry, and authentication settings, copied at construction
     * @return the REST engine, which the caller must close
     * @throws delta.io.unified.exceptions.RustKernelException if the configuration is invalid
     */
    static Engine restEngine(String baseUrl, RestEndpointConfig endpoint, RestEngineConfig config) {
        return restEngine(baseUrl, endpoint, config.options());
    }

    /** Closes the engine after all resources created from it have been closed. */
    @Override
    void close();
}
