package delta.io.unified;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.Map;

import delta.io.unified.exceptions.DeltaException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Assertions for the native diagnostics from loading a directory without a Delta log. */
public final class RustDiagnosticsAssertions {
    private RustDiagnosticsAssertions() {}

    /** Checks the structured native condition, SQLSTATE, and table-path argument. */
    public static void assertMissingTableError(DeltaException delta, String path) {
        assertEquals("DELTA_PATH_DOES_NOT_EXIST", delta.condition());
        assertEquals("42K03", delta.sqlState().orElseThrow());
        assertEquals(Map.of("path", path), delta.parameters());
    }

    /** Checks both the copied diagnostics and the trace rendered by the Java exception. */
    public static void assertMissingTableDiagnostics(Throwable error, DeltaException delta) {
        assertEquals(List.of("No table version found."), delta.sourceMessages());
        String trace = stackTrace(error);
        assertTrue(trace.contains("Rust source: No table version found."), trace);
        boolean capture = expectsBacktrace();
        assertEquals(capture, delta.backtrace().isPresent(), trace);
        assertEquals(capture, trace.contains("Rust backtrace:"), trace);
        delta.backtrace().ifPresent(backtrace -> {
            assertTrue(backtrace.contains("delta_kernel::snapshot::builder::"), backtrace);
            assertTrue(backtrace.contains("kernel/src/snapshot/builder.rs:"), backtrace);
            assertTrue(trace.contains(backtrace), trace);
        });
    }

    /** Returns the complete text printed by the Java exception. */
    public static String stackTrace(Throwable error) {
        StringWriter output = new StringWriter();
        error.printStackTrace(new PrintWriter(output));
        return output.toString();
    }

    private static boolean expectsBacktrace() {
        String expected = System.getProperty("delta.kernel.test.expectBacktrace");
        if (expected != null) {
            return Boolean.parseBoolean(expected);
        }

        // Maven and IDE runs can use either of Rust's environment settings.
        String capture = System.getenv("RUST_LIB_BACKTRACE");
        if (capture == null) {
            capture = System.getenv("RUST_BACKTRACE");
        }
        return capture != null && !"0".equals(capture);
    }
}
