package delta.io.unified.engine;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Resilience and transport settings for a REST-backed engine: automatic retries,
 * ambiguous-write verification, TLS material, and extra static request headers.
 *
 * <p>Defaults are empty: no retries, no ambiguous-write verification, no TLS client
 * material, and no extra headers.
 * Assign fields directly before constructing an engine. Option values are validated by Rust
 * when the engine is constructed.
 */
public final class RestEngineConfig {

    /** Maximum automatic retries for transient failures; {@code 0} disables retries. */
    public int maxRetries;

    /** Read an object back after an ambiguous write; defaults to {@code false}. */
    public boolean verifyOnAmbiguous;

    /** Client-certificate PEM path, or {@code null}. Set cert, key, and CA paths together. */
    public String tlsCertPath;

    /** Client private-key PEM path, or {@code null}. */
    public String tlsKeyPath;

    /** CA-bundle PEM path used to verify the server, or {@code null}. */
    public String tlsCaPath;

    /**
     * Accept server certificate hostname mismatches for test environments; defaults to
     * {@code false}. Certificate trust and validity checks remain enabled. With rustls,
     * verification uses webpki with system roots loaded when the client is built plus the
     * configured CA certificate.
     */
    public boolean tlsAllowInvalidHostnames;

    /** Comma-separated {@code host=ip:port} DNS overrides, or {@code null}. */
    public String tlsDnsOverride;

    /** Per-request timeout in seconds, or {@code null} to use the default. */
    public Long tlsTimeoutSecs;

    /** Additional static request headers; initially empty. */
    public Map<String, String> staticHeaders = new LinkedHashMap<>();

    /** Creates settings with no retries, client TLS material, or extra headers. */
    public RestEngineConfig() {}

    /**
     * Returns immutable REST engine-builder options, omitting settings that use kernel defaults.
     *
     * @return option names and values accepted by {@link Engine#restEngine(String,
     *     RestEndpointConfig, Map)}
     */
    public Map<String, String> options() {
        Map<String, String> options = new LinkedHashMap<>();
        staticHeaders.forEach((name, value) -> options.put("header." + name, value));
        if (maxRetries != 0) {
            options.put("retry.max_retries", Integer.toString(maxRetries));
        }
        if (verifyOnAmbiguous) {
            options.put("put.verify_on_ambiguous", "true");
        }
        putIfPresent(options, "tls.cert_path", tlsCertPath);
        putIfPresent(options, "tls.key_path", tlsKeyPath);
        putIfPresent(options, "tls.ca_path", tlsCaPath);
        if (tlsAllowInvalidHostnames) {
            options.put("tls.allow_invalid_hostnames", "true");
        }
        putIfPresent(options, "tls.dns_override", tlsDnsOverride);
        if (tlsTimeoutSecs != null) {
            options.put("tls.timeout_secs", Long.toString(tlsTimeoutSecs));
        }
        return Collections.unmodifiableMap(options);
    }

    private static void putIfPresent(Map<String, String> options, String key, String value) {
        if (value != null) {
            options.put(key, value);
        }
    }
}
