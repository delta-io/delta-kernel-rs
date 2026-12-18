package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static delta.io.unified.RustDiagnosticsAssertions.stackTrace;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import delta.io.unified.exceptions.CommitVersionGapException;
import delta.io.unified.exceptions.KernelError;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.internal.ffi.bindings.ExternResultUsize;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.KernelErrorInfo;
import org.junit.jupiter.api.Tag;

/**
 * Tests {@link ErrorCallback}'s cross-thread contract. An engine's persistent callback is built
 * on the engine-creation thread but the kernel invokes it from whatever thread makes the failing
 * call, so it must be backed by a {@link FfiScope#shared shared} scope. Allocates the buffer
 * from the real runtime, so it is native-only.
 */
class ErrorCallbackTest {

    private static Pointer captureKernel(
            ErrorCallback callback, int code, Pointer message, long length) {
        KernelErrorInfo info = new KernelErrorInfo(FfiRuntime.runtime());
        info.code.set(code);
        info.message.ptr.set(message);
        info.message.len.set(length);
        info.sources.ptr.set((Pointer) null);
        info.sources.len.set(0);
        return callback.captureKernel(Struct.getMemory(info));
    }

    private static Pointer utf8(Runtime runtime, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Pointer p = jnr.ffi.Memory.allocateDirect(runtime, bytes.length);
        p.put(0, bytes, 0, bytes.length);
        return p;
    }

    @Test
    void shimCreatedKernelErrorCrossesTheAllocatorTable() {
        try (FfiScope scope = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(scope, FfiRuntime.runtime());
            ExternResultUsize result = new ExternResultUsize(FfiRuntime.runtime());
            FfiRuntime.lib().kernel_visit_field_primitive(
                null, -1, null, 0, true, null, null, callback.allocators(), result);
            RustKernelException error = assertThrows(RustKernelException.class,
                () -> KernelErrors.unwrap("invalid field kind", result, callback));
            assertEquals(0, error.etype());
            assertEquals("kernel_visit_field_primitive: unknown kind", error.getMessage());
            assertFalse(callback.hadError());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "\nbacktrace"})
    void commitVersionGapPreservesUnsignedVersionsAndDiagnostics(String suffix) {
        String message = "Expected commit version 2, but the next available commit is "
            + "18446744073709551615." + suffix;
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope owner = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(owner, runtime);
            try (FfiScope input = FfiScope.confined()) {
                var text = input.allocUtf8(message);
                captureKernel(callback, KernelError.MissingVersionError.discriminant(),
                    text.pointer(), text.size());
            }
            CommitVersionGapException error = assertInstanceOf(CommitVersionGapException.class,
                callback.toException("commit_range_commit_files_next"));
            assertEquals(2, error.getExpectedVersion());
            assertEquals(-1L, error.getObservedVersion());
            assertEquals(KernelError.MissingVersionError.discriminant(), error.etype());
            assertEquals(message, error.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"Table version 2 is missing or unavailable for this log operation.",
        "Expected commit version 2, but the next available commit is 18446744073709551616."})
    void otherMissingVersionMessagesKeepTheirNativeError(String message) {
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(scope, runtime);
            captureKernel(callback, KernelError.MissingVersionError.discriminant(),
                utf8(runtime, message), message.length());
            var error = callback.toException("commit_range_commit_files_next");
            assertEquals(RustKernelException.class, error.getClass());
            assertEquals(message, error.getMessage());
        }
    }

    @Test
    void copiesKernelSourcesInOrderAndPreservesTheCallbackCause() {
        try (FfiScope owner = FfiScope.confined(); FfiScope input = FfiScope.confined()) {
            Runtime runtime = FfiRuntime.runtime();
            ErrorCallback callback = new ErrorCallback(owner, runtime);
            KernelErrorInfo info = new KernelErrorInfo(runtime);
            info.useMemory(input.alloc(Struct.size(info)).pointer());
            info.code.set(8);
            List<String> sources = List.of("storage operation", "connection reset");
            info.sources.ptr.set(input.allocStringSlices(sources).pointer());
            info.sources.len.set(sources.size());
            assertNotNull(callback.captureKernel(Struct.getMemory(info)));

            Throwable callbackFailure = new InterruptedException("cancelled");
            CallbackError.set(callbackFailure);
            RustKernelException error = assertInstanceOf(
                RustKernelException.class, callback.toException("read"));
            assertSame(callbackFailure, error.getCause());
            assertEquals(8, error.etype());
            assertEquals(sources, error.sourceMessages());
            String trace = stackTrace(error);
            assertTrue(trace.contains("Rust source: storage operation"), trace);
            assertTrue(trace.contains("Rust source: connection reset"), trace);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 1})
    void invalidKernelSourcesPreserveTheNativeError(long count) {
        try (FfiScope scope = FfiScope.confined()) {
            Runtime runtime = FfiRuntime.runtime();
            ErrorCallback callback = new ErrorCallback(scope, runtime);
            KernelErrorInfo info = new KernelErrorInfo(runtime);
            info.useMemory(scope.alloc(Struct.size(info)).pointer());
            var message = scope.allocUtf8OrEmpty("read failed");
            info.code.set(8);
            info.message.ptr.set(message.pointer());
            info.message.len.set(message.size());
            info.sources.ptr.set((Pointer) null);
            info.sources.len.set(count);
            assertNotNull(callback.captureKernel(Struct.getMemory(info)));

            RustKernelException error = assertInstanceOf(
                RustKernelException.class, callback.toException("read"));
            assertEquals(8, error.etype());
            assertEquals("read failed", error.getMessage());
            assertEquals(List.of(), error.sourceMessages());
        }
    }

    /**
     * Regression: with a shared scope the kernel can invoke the callback from a thread other than
     * the one that built it -- e.g. a streaming commit on the stream-execution thread. It must
     * capture the message and return a non-null connector error pointer from that thread.
     */
    @Tag("native-only")
    @Test
    void sharedCallbackWorksFromANonOwnerThread() throws Exception {
        Runtime runtime = FfiRuntime.runtime();
        FfiScope scope = FfiScope.shared();
        ErrorCallback cb = new ErrorCallback(scope, runtime);
        String kernelMsg = "Error interacting with object store: commit failed";
        Pointer msgPtr = utf8(runtime, kernelMsg);
        int msgLen = kernelMsg.getBytes(StandardCharsets.UTF_8).length;

        AtomicReference<Pointer> ret = new AtomicReference<>();
        AtomicReference<RustKernelException> reported = new AtomicReference<>();
        AtomicReference<Throwable> caught = new AtomicReference<>();
        Thread streamThread = new Thread(() -> {
            try {
                ret.set(captureKernel(cb, 8, msgPtr, msgLen));
                reported.set(assertInstanceOf(RustKernelException.class, cb.toException("commit")));
                assertFalse(cb.hadError());
            } catch (Throwable t) {
                caught.set(t);
            }
        }, "stream execution thread");
        streamThread.start();
        streamThread.join();

        assertNull(caught.get(), "callback must not throw from a non-owner thread");
        assertNotNull(ret.get(), "callback must return a non-null error pointer");
        assertEquals(8, ret.get().getInt(0), "connector error discriminant must be written");
        assertEquals(8, reported.get().etype());
        assertEquals(kernelMsg, reported.get().getMessage(),
            "real kernel message must be captured, not the upcall-failed fallback");
        scope.close();
    }

    /**
     * The contrast that motivates the shared scope: a confined callback invoked from a non-owner
     * thread cannot write its buffer (the confinement assertion fires and is caught), so it returns
     * null -- which is exactly why the persistent engine callback must use a shared scope.
     */
    @Tag("native-only")
    @Test
    void confinedCallbackCannotReturnBufferFromANonOwnerThread() throws Exception {
        Runtime runtime = FfiRuntime.runtime();
        FfiScope scope = FfiScope.confined();
        ErrorCallback cb = new ErrorCallback(scope, runtime);
        Pointer msgPtr = utf8(runtime, "commit failed");
        int msgLen = "commit failed".getBytes(StandardCharsets.UTF_8).length;

        AtomicReference<Pointer> ret = new AtomicReference<>();
        AtomicReference<RustKernelException> reported = new AtomicReference<>();
        AtomicReference<Throwable> caught = new AtomicReference<>();
        Thread other = new Thread(() -> {
            try {
                ret.set(captureKernel(cb, 8, msgPtr, msgLen));
                reported.set(assertInstanceOf(RustKernelException.class, cb.toException("commit")));
            } catch (Throwable t) {
                caught.set(t);
            }
        });
        other.start();
        other.join();

        assertNull(caught.get(), "the confinement failure is caught, not thrown across libffi");
        assertNull(ret.get(), "a confined callback cannot hand back its buffer off-thread");
        assertEquals(8, reported.get().etype());
        assertEquals("commit failed", reported.get().getMessage());
        scope.close();
    }

    /** The error buffer is allocated once and handed back on every call. */
    @Tag("native-only")
    @Test
    void reusesOneBufferAcrossCalls() {
        FfiScope scope = FfiScope.confined();
        ErrorCallback cb = new ErrorCallback(scope, FfiRuntime.runtime());
        Pointer first = captureKernel(cb, 1, null, 0);
        assertNotNull(first);
        assertEquals(1, first.getInt(0), "first call writes its own etype");
        Pointer second = captureKernel(cb, 2, null, 0);
        assertEquals(first.address(), second.address(),
            "callback must reuse a single error buffer");
        assertEquals(2, second.getInt(0), "etype reflects the latest call");
        scope.close();
    }

    /** Concurrent callers consume the error captured on their own thread. */
    @Tag("native-only")
    @Test
    void concurrentCallsKeepErrorsOnTheCallingThread() throws Exception {
        Runtime runtime = FfiRuntime.runtime();
        FfiScope scope = FfiScope.shared();
        ErrorCallback cb = new ErrorCallback(scope, runtime);
        int threads = 8;
        CyclicBarrier allErrorsCaptured = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Callable<RustKernelException>> tasks = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int etype = t + 1;
            tasks.add(() -> {
                String message = "error-" + etype;
                byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
                assertNotNull(captureKernel(cb, etype, utf8(runtime, message), bytes.length));
                allErrorsCaptured.await(30, TimeUnit.SECONDS);
                RustKernelException error = assertInstanceOf(
                    RustKernelException.class, cb.toException("commit"));
                assertFalse(cb.hadError());
                return error;
            });
        }
        try {
            List<Future<RustKernelException>> results = pool.invokeAll(tasks);
            for (int i = 0; i < threads; i++) {
                RustKernelException error = results.get(i).get();
                assertEquals(i + 1, error.etype());
                assertEquals("error-" + (i + 1), error.getMessage());
            }
        } finally {
            pool.shutdownNow();
            scope.close();
        }
    }

    @Tag("native-only")
    @Test
    void reusedWorkerDoesNotRetainConsumedErrors() throws Exception {
        ErrorCallback cb = new ErrorCallback(FfiScope.shared(), FfiRuntime.runtime());
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Thread firstWorker = pool.submit(() -> {
                assertNotNull(captureKernel(cb, 8, null, 0));
                assertEquals(8, assertInstanceOf(
                    RustKernelException.class, cb.toException("first")).etype());
                return Thread.currentThread();
            }).get();
            Thread reusedWorker = pool.submit(() -> {
                assertFalse(cb.hadError());
                assertEquals(-1, cb.lastEtype());
                assertNull(cb.lastMessage());
                // A failure without another callback must not reuse the previous error.
                assertEquals(-1, assertInstanceOf(
                    RustKernelException.class, cb.toException("without_callback")).etype());
                assertNotNull(captureKernel(cb, 11, null, 0));
                assertEquals(11, assertInstanceOf(
                    RustKernelException.class, cb.toException("second")).etype());
                assertFalse(cb.hadError());
                return Thread.currentThread();
            }).get();
            assertEquals(firstWorker, reusedWorker);
        } finally {
            pool.shutdownNow();
            cb.close();
        }
    }

    @Tag("native-only")
    @Test
    void explicitCallbackErrorIsConsumedOnce() {
        ErrorCallback cb = new ErrorCallback(FfiScope.confined(), FfiRuntime.runtime());
        try {
            assertNotNull(captureKernel(cb, 8, utf8(FfiRuntime.runtime(), "read failed"), 11));
            RustKernelException error = assertInstanceOf(
                RustKernelException.class, KernelErrors.tagError("read", -1, 1, cb));
            assertEquals(8, error.etype());
            assertEquals("read failed", error.getMessage());
            assertFalse(cb.hadError());
            RustKernelException fallback = assertInstanceOf(
                RustKernelException.class, KernelErrors.tagError("next", 11, 1, cb));
            assertEquals(11, fallback.etype());
            assertTrue(fallback.getMessage().startsWith("next failed:"));
        } finally {
            cb.close();
        }
    }

    @Tag("native-only")
    @Test
    void closeDiscardsPendingErrorOnClosingThread() {
        ErrorCallback cb = new ErrorCallback(FfiScope.confined(), FfiRuntime.runtime());
        assertNotNull(captureKernel(cb, 8, null, 0));
        assertTrue(cb.hadError());
        cb.close();
        assertFalse(cb.hadError());
        assertEquals(-1, cb.lastEtype());
        assertNull(cb.lastMessage());
    }

    /**
     * When the kernel returns an error tag without invoking the callback (rare but ABI-allowed),
     * {@link ErrorCallback#toException} weaves {@code operation} + etype into a synthesized
     * message instead of a kernel-supplied one.
     */
    @Tag("native-only")
    @Test
    void toExceptionSynthesizesWhenKernelNeverInvokedCallback() {
        FfiScope scope = FfiScope.confined();
        ErrorCallback cb = new ErrorCallback(scope, FfiRuntime.runtime());  // no upcall
        RustKernelException ex = assertInstanceOf(
            RustKernelException.class, cb.toException("engine_builder_build"));
        assertEquals("engine_builder_build failed (etype=-1): no kernel message", ex.getMessage());
        scope.close();
    }

    /**
     * A message longer than the cap is truncated to the cap with a suffix recording the original
     * length, rather than dropped -- bounds a corrupt-slice OOM while keeping a useful prefix.
     */
    @Tag("native-only")
    @Test
    void oversizeMessageIsCappedWithTruncationSuffix() {
        Runtime runtime = FfiRuntime.runtime();
        FfiScope scope = FfiScope.confined();
        ErrorCallback cb = new ErrorCallback(scope, runtime);
        int cap = 64 * 1024;
        int big = cap + 100;
        byte[] msgBytes = new byte[big];
        java.util.Arrays.fill(msgBytes, (byte) 'x');
        Pointer msgPtr = jnr.ffi.Memory.allocateDirect(runtime, big);
        msgPtr.put(0, msgBytes, 0, big);

        assertNotNull(captureKernel(cb, 3, msgPtr, big));
        String msg = cb.lastMessage();
        String suffix = "...<truncated from " + big + " bytes>";
        assertTrue(msg.endsWith(suffix), "truncation suffix must be appended");
        assertEquals(cap, msg.length() - suffix.length(), "prefix must be capped at the limit");
        scope.close();
    }
}
