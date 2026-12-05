package delta.io.unified;

import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import delta.io.unified.engine.Engine;
import delta.io.unified.engine.RestEndpointConfig;
import delta.io.unified.engine.RestEngineConfig;
import delta.io.unified.exceptions.RustKernelException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestEngineTest {
    private static final RestEndpointConfig ENDPOINT = new RestEndpointConfig(
        "files", "directories", "page_token", "start_from", "recursive", "overwrite",
        "contents", "nextPageToken", "path", "size", "isDirectory", "lastModified", null);

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void acceptsExplicitHostnameVerificationOption(boolean value) {
        RestEngineConfig config = new RestEngineConfig();
        config.tlsAllowInvalidHostnames = value;
        try (Engine engine = Engine.restEngine("http://127.0.0.1/", ENDPOINT, config)) {
            assertFalse(engine.isClosed());
        }
    }

    @Test
    void rejectsInvalidHostnameVerificationOption() {
        RustKernelException error = assertThrows(RustKernelException.class,
            () -> Engine.restEngine("http://127.0.0.1/", ENDPOINT,
                Map.of("tls.allow_invalid_hostnames", "invalid")));
        assertTrue(error.getMessage().contains("tls.allow_invalid_hostnames"));
    }

    @ParameterizedTest
    @MethodSource("invalidConfigurations")
    void rustRejectsInvalidTypedConfiguration(RestEngineConfig config, String message) {
        RustKernelException error = assertThrows(RustKernelException.class,
            () -> Engine.restEngine("http://127.0.0.1/", ENDPOINT, config));
        assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    private static Stream<Arguments> invalidConfigurations() {
        RestEngineConfig retries = new RestEngineConfig();
        retries.maxRetries = -1;
        RestEngineConfig timeout = new RestEngineConfig();
        timeout.tlsTimeoutSecs = -1L;
        RestEngineConfig partialTls = new RestEngineConfig();
        partialTls.tlsCertPath = "";
        RestEngineConfig dns = new RestEngineConfig();
        dns.tlsDnsOverride = "invalid";
        RestEngineConfig headerName = new RestEngineConfig();
        headerName.staticHeaders.put("bad\nname", "value");
        RestEngineConfig headerValue = new RestEngineConfig();
        headerValue.staticHeaders.put("X-Test", "bad\nvalue");
        return Stream.of(
            Arguments.of(retries, "retry.max_retries"),
            Arguments.of(timeout, "tls.timeout_secs"),
            Arguments.of(partialTls, "partial mTLS config"),
            Arguments.of(dns, "invalid DNS override"),
            Arguments.of(headerName, "invalid HTTP header name"),
            Arguments.of(headerValue, "failed to parse header value"));
    }

    @Test
    void acceptsDefaultHostnameVerificationConfiguration() {
        try (Engine engine = Engine.restEngine("http://127.0.0.1/", ENDPOINT,
                new RestEngineConfig())) {
            assertFalse(engine.isClosed());
        }
    }
}
