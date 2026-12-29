package delta.io.unified;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import delta.io.unified.engine.RestEngineConfig;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestEngineConfigTest {
    @Test
    void defaultsPreserveHostnameVerificationAndOmitOptions() {
        RestEngineConfig config = new RestEngineConfig();
        assertFalse(config.tlsAllowInvalidHostnames);
        assertTrue(config.options().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void hostnameVerificationSettingMapsToKernelOption(boolean allowInvalidHostnames) {
        RestEngineConfig config = new RestEngineConfig();
        config.tlsAllowInvalidHostnames = allowInvalidHostnames;
        Map<String, String> expected = allowInvalidHostnames
            ? Map.of("tls.allow_invalid_hostnames", "true") : Map.of();
        assertEquals(expected, config.options());
    }

    @Test
    void transportAndRetrySettingsMapToKernelOptions() {
        RestEngineConfig config = new RestEngineConfig();
        config.maxRetries = 3;
        config.verifyOnAmbiguous = true;
        config.tlsCertPath = "/cert.pem";
        config.tlsKeyPath = "/key.pem";
        config.tlsCaPath = "/ca.pem";
        config.tlsAllowInvalidHostnames = true;
        config.tlsDnsOverride = "host=127.0.0.1:443";
        config.tlsTimeoutSecs = 30L;
        config.staticHeaders.put("Authorization", "Bearer test");
        assertEquals(Map.of(
            "retry.max_retries", "3",
            "put.verify_on_ambiguous", "true",
            "tls.cert_path", "/cert.pem",
            "tls.key_path", "/key.pem",
            "tls.ca_path", "/ca.pem",
            "tls.allow_invalid_hostnames", "true",
            "tls.dns_override", "host=127.0.0.1:443",
            "tls.timeout_secs", "30",
            "header.Authorization", "Bearer test"), config.options());
    }

    @Test
    void optionsAreAnImmutableSnapshotOfMutableSettings() {
        RestEngineConfig config = new RestEngineConfig();
        config.staticHeaders.put("A", "1");
        Map<String, String> options = config.options();
        config.staticHeaders.put("A", "2");
        config.maxRetries = 3;
        assertEquals(Map.of("header.A", "1"), options);
        assertEquals(Map.of("header.A", "2", "retry.max_retries", "3"), config.options());
        assertThrows(UnsupportedOperationException.class,
            () -> options.put("tls.allow_invalid_hostnames", "true"));
    }

    @Test
    void invalidOptionValuesArePreservedForRustValidation() {
        RestEngineConfig config = new RestEngineConfig();
        config.maxRetries = -1;
        config.tlsTimeoutSecs = -1L;
        config.tlsCertPath = "";
        assertEquals(Map.of(
            "retry.max_retries", "-1",
            "tls.timeout_secs", "-1",
            "tls.cert_path", ""), config.options());
    }
}
