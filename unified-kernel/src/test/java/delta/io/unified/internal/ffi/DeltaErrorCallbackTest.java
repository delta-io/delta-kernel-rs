package delta.io.unified.internal.ffi;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;

import jnr.ffi.Pointer;
import jnr.ffi.Struct;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import delta.io.unified.Snapshot;
import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.DeltaException;
import delta.io.unified.internal.ffi.bindings.DeltaErrorInfo;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.FfiStringMapEntry;
import delta.io.unified.internal.ffi.bindings.KernelStringSlice;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

import static delta.io.unified.RustDiagnosticsAssertions.assertMissingTableDiagnostics;
import static delta.io.unified.RustDiagnosticsAssertions.assertMissingTableError;
import static delta.io.unified.RustDiagnosticsAssertions.stackTrace;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeltaErrorCallbackTest {
    @TempDir
    Path temporary;

    @Test
    void missingTableCrossesTheNativeBoundaryAsADeltaError() {
        String path = temporary.toUri().toString();
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            DeltaException error = assertThrows(DeltaException.class,
                () -> Snapshot.load(engine, path));
            assertMissingTableError(error, path);
            assertMissingTableDiagnostics(error, error);
        }
    }

    @Test
    void concurrentNativeErrorsKeepTheirOwnParameters() throws Exception {
        var pool = Executors.newFixedThreadPool(8);
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            assertThrows(DeltaException.class,
                () -> Snapshot.load(engine, temporary.toUri().toString()));
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                Path path = Files.createDirectory(temporary.resolve("missing-" + i));
                tasks.add(() -> {
                    DeltaException error = assertThrows(DeltaException.class,
                        () -> Snapshot.load(engine, path.toUri().toString()));
                    assertMissingTableError(error, path.toUri().toString());
                    assertEquals(List.of("No table version found."), error.sourceMessages());
                    return null;
                });
            }
            for (var result : pool.invokeAll(tasks)) result.get();
        } finally {
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "false,false,false", "false,false,true", "false,true,false", "false,true,true",
        "true,false,false", "true,false,true", "true,true,false", "true,true,true"
    })
    void copiesBorrowedDetailsAndConsumesThemOnce(
            boolean hasSqlState, boolean hasBacktrace, boolean hasSources) {
        try (FfiScope owner = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(owner, FfiRuntime.runtime());
            try (FfiScope input = FfiScope.confined()) {
                DeltaErrorInfo info = new DeltaErrorInfo(FfiRuntime.runtime());
                info.useMemory(input.alloc(Struct.size(info)).pointer());
                put(input, info.condition, "DELTA_VERSIONS_NOT_CONTIGUOUS");
                put(input, info.message, "gap: 0,2\u0000\u6771\u4eac");
                info.sql_state.tag.set(hasSqlState
                    ? FfiConverterUtils.OPTIONAL_SOME : FfiConverterUtils.OPTIONAL_NONE);
                if (hasSqlState) put(input, info.sql_state.some, "KD00C");
                info.backtrace.tag.set(hasBacktrace
                    ? FfiConverterUtils.OPTIONAL_SOME : FfiConverterUtils.OPTIONAL_NONE);
                if (hasBacktrace) {
                    put(input, info.backtrace.some, "0: kernel::original\u0000\u6771\u4eac");
                }
                if (hasSources) {
                    putSources(input, info, "loading log", "storage failure");
                } else {
                    info.sources.len.set(0);
                }
                FfiStringMapEntry entry = new FfiStringMapEntry(FfiRuntime.runtime());
                entry.useMemory(input.alloc(Struct.size(entry)).pointer());
                put(input, entry.key, "versionList");
                put(input, entry.value, "0,2\u0000\u6771\u4eac");
                info.parameters.ptr.set(Struct.getMemory(entry));
                info.parameters.len.set(1);
                assertNotNull(callback.captureDelta(Struct.getMemory(info)));
                put(input, info.condition, "overwritten");
                put(input, entry.value, "overwritten");
            }
            Throwable cause = new InterruptedException("cancelled");
            CallbackError.set(cause);
            DeltaException error = assertInstanceOf(
                DeltaException.class, callback.toException("snapshot"));
            assertSame(cause, error.getCause());
            assertNull(CallbackError.take());
            assertEquals("snapshot", error.op());
            assertEquals("DELTA_VERSIONS_NOT_CONTIGUOUS", error.condition());
            assertEquals(hasSqlState ? "KD00C" : null, error.sqlState().orElse(null));
            assertEquals(Map.of("versionList", "0,2\u0000\u6771\u4eac"), error.parameters());
            assertEquals("gap: 0,2\u0000\u6771\u4eac", error.getMessage());
            assertEquals(hasBacktrace ? "0: kernel::original\u0000\u6771\u4eac" : null,
                error.backtrace().orElse(null));
            assertEquals(hasSources ? List.of("loading log", "storage failure") : List.of(),
                error.sourceMessages());
            assertEquals(hasBacktrace || hasSources ? 1 : 0, error.getSuppressed().length);
            String trace = stackTrace(error);
            assertEquals(hasBacktrace, trace.contains("Rust backtrace:"), trace);
            assertEquals(hasBacktrace, trace.contains("kernel::original"), trace);
            assertEquals(hasSources, trace.contains("Rust source: loading log"), trace);
            assertEquals(hasSources, trace.contains("Rust source: storage failure"), trace);
            assertFalse(trace.contains("Caused by: storage failure"), trace);
            if (hasBacktrace || hasSources) {
                assertEquals(0, error.getSuppressed()[0].getStackTrace().length);
            }
            assertThrows(UnsupportedOperationException.class,
                () -> error.parameters().put("other", "value"));
            assertThrows(UnsupportedOperationException.class,
                () -> error.sourceMessages().add("other"));
            assertFalse(callback.hadError());
            assertFalse(callback.toException("next") instanceof DeltaException);
        }
    }

    @Test
    void truncatesBacktracesAfterTheFirst64KiB() {
        try (FfiScope owner = FfiScope.confined(); FfiScope input = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(owner, FfiRuntime.runtime());
            DeltaErrorInfo info = new DeltaErrorInfo(FfiRuntime.runtime());
            info.useMemory(input.alloc(Struct.size(info)).pointer());
            put(input, info.condition, "DELTA_PATH_DOES_NOT_EXIST");
            put(input, info.message, "missing");
            info.sql_state.tag.set(FfiConverterUtils.OPTIONAL_NONE);
            info.backtrace.tag.set(FfiConverterUtils.OPTIONAL_SOME);
            int byteLimit = 64 * 1024;
            String prefix = "0: kernel::origin\n";
            String trace = prefix + "a".repeat(byteLimit)
                + "discarded tail";
            put(input, info.backtrace.some, trace);
            info.sources.len.set(0);
            assertNotNull(callback.captureDelta(Struct.getMemory(info)));
            DeltaException error = assertInstanceOf(
                DeltaException.class, callback.toException("snapshot"));
            String copied = error.backtrace().orElseThrow();
            assertTrue(copied.startsWith(prefix));
            assertFalse(copied.contains("discarded tail"));
            assertEquals(trace.substring(0, byteLimit)
                + "...<truncated from " + trace.length() + " bytes>", copied);
        }
    }

    @Test
    void retainsTheRootWhenTruncatingSources() {
        try (FfiScope owner = FfiScope.confined(); FfiScope input = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(owner, FfiRuntime.runtime());
            DeltaErrorInfo info = new DeltaErrorInfo(FfiRuntime.runtime());
            info.useMemory(input.alloc(Struct.size(info)).pointer());
            put(input, info.condition, "DELTA_PATH_DOES_NOT_EXIST");
            put(input, info.message, "missing");
            info.sql_state.tag.set(FfiConverterUtils.OPTIONAL_NONE);
            info.backtrace.tag.set(FfiConverterUtils.OPTIONAL_NONE);
            String[] sources = new String[65];
            for (int i = 0; i < sources.length; i++) sources[i] = "cause-" + i;
            putSources(input, info, sources);
            assertNotNull(callback.captureDelta(Struct.getMemory(info)));
            DeltaException error = assertInstanceOf(
                DeltaException.class, callback.toException("snapshot"));
            List<String> expected = new ArrayList<>(List.of(sources).subList(0, 63));
            expected.add("cause-64");
            assertEquals(expected, error.sourceMessages());
            String trace = stackTrace(error);
            assertTrue(trace.contains("Rust sources omitted: 1\n\tRust source: cause-64"), trace);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 1})
    void invalidSourcesPreserveTheDeltaError(long count) {
        try (FfiScope scope = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(scope, FfiRuntime.runtime());
            DeltaErrorInfo info = new DeltaErrorInfo(FfiRuntime.runtime());
            info.useMemory(scope.alloc(Struct.size(info)).pointer());
            put(scope, info.condition, "DELTA_PATH_DOES_NOT_EXIST");
            info.sql_state.tag.set(FfiConverterUtils.OPTIONAL_NONE);
            info.backtrace.tag.set(FfiConverterUtils.OPTIONAL_NONE);
            put(scope, info.message, "missing table");
            info.sources.ptr.set((Pointer) null);
            info.sources.len.set(count);
            assertNotNull(callback.captureDelta(Struct.getMemory(info)));
            DeltaException error = assertInstanceOf(
                DeltaException.class, callback.toException("snapshot"));
            assertEquals("DELTA_PATH_DOES_NOT_EXIST", error.condition());
            assertEquals("missing table", error.getMessage());
            assertEquals(List.of(), error.sourceMessages());
        }
    }

    @Test
    void invalidBacktraceTagPreservesTheDeltaErrorAndItsSources() {
        try (FfiScope scope = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(scope, FfiRuntime.runtime());
            DeltaErrorInfo info = new DeltaErrorInfo(FfiRuntime.runtime());
            info.useMemory(scope.alloc(Struct.size(info)).pointer());
            put(scope, info.condition, "DELTA_PATH_DOES_NOT_EXIST");
            put(scope, info.message, "missing table");
            info.sql_state.tag.set(FfiConverterUtils.OPTIONAL_NONE);
            info.backtrace.tag.set(2);
            putSources(scope, info, "No table version found.");
            assertNotNull(callback.captureDelta(Struct.getMemory(info)));
            DeltaException error = assertInstanceOf(
                DeltaException.class, callback.toException("snapshot"));
            assertEquals("DELTA_PATH_DOES_NOT_EXIST", error.condition());
            assertEquals("missing table", error.getMessage());
            assertEquals(List.of("No table version found."), error.sourceMessages());
            assertTrue(error.backtrace().isEmpty());
        }
    }

    @Test
    void invalidDescriptorReturnsNullWithoutUnwindingThroughNativeCode() {
        try (FfiScope scope = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(scope, FfiRuntime.runtime());
            DeltaErrorInfo info = new DeltaErrorInfo(FfiRuntime.runtime());
            info.useMemory(scope.alloc(Struct.size(info)).pointer());
            info.parameters.len.set(-1);
            assertNull(callback.captureDelta(Struct.getMemory(info)));
            assertNotNull(callback.toException("invalid").getMessage());
            assertFalse(callback.hadError());
        }
    }

    private static void put(FfiScope scope, KernelStringSlice target, String value) {
        ScopedPointer bytes = scope.allocUtf8OrEmpty(value);
        target.ptr.set(bytes.pointer());
        target.len.set(bytes.size());
    }

    private static void putSources(FfiScope scope, DeltaErrorInfo info, String... sources) {
        info.sources.ptr.set(scope.allocStringSlices(List.of(sources)).pointer());
        info.sources.len.set(sources.length);
    }
}
