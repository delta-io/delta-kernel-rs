package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import delta.io.unified.exceptions.CommitVersionGapException;
import delta.io.unified.exceptions.DeltaException;
import delta.io.unified.exceptions.KernelError;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.exceptions.RustException.Diagnostics;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.internal.ffi.bindings.AllocateDeltaErrorFn;
import delta.io.unified.internal.ffi.bindings.AllocateKernelErrorFn;
import delta.io.unified.internal.ffi.bindings.DeltaErrorInfo;
import delta.io.unified.internal.ffi.bindings.ErrorAllocators;
import delta.io.unified.internal.ffi.bindings.FfiSliceFfiStringMapEntry;
import delta.io.unified.internal.ffi.bindings.FfiSliceKernelStringSlice;
import delta.io.unified.internal.ffi.bindings.FfiStringMapEntry;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.KernelErrorInfo;
import delta.io.unified.internal.ffi.bindings.KernelStringSlice;
import delta.io.unified.internal.ffi.bindings.OptionalValueKernelStringSlice;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

/**
 * Owns the Kernel and Delta error callbacks and copies their borrowed diagnostics into Java.
 *
 * <p>Persistent engine callbacks require a shared scope and must remain reachable until the engine
 * is freed. Per-call callbacks may use a confined scope. Each calling thread captures one error;
 * consume it with {@link #toException} immediately after the failed downcall. Nested failures on
 * one thread replace its pending error.
 *
 * <p>The connector-owned result buffer is reused. Its discriminant is only a fallback; concurrent
 * callers must use their thread's captured diagnostics. Kernel treats this buffer as opaque.
 * Closing the scope requires all native calls and callbacks to have finished.
 */
public final class ErrorCallback {

    /** Byte limit for each string copied from the error callback. */
    private static final int MAX_ERROR_STRING_BYTES = 64 * 1024;
    /** Maximum source messages copied, including the root cause. */
    private static final int MAX_SOURCE_MESSAGES = 64;
    private static final int MAX_ERROR_PARAMETERS = 1024;

    private final FfiScope scope;
    private final Runtime runtime;
    private final ErrorAllocators allocators;
    private final AllocateKernelErrorFn kernelCallback = (context, info) -> captureKernel(info);
    private final AllocateDeltaErrorFn deltaCallback = (context, info) -> captureDelta(info);
    /** Allocated once from {@link #scope}; reused across calls. */
    private final ScopedPointer errorBuffer;
    private final ThreadLocal<CapturedError> pendingError = new ThreadLocal<>();

    /**
     * @param scope native-memory scope for the callbacks and result buffer; must outlive every
     *     kernel call that may invoke this callback. Pass a {@link FfiScope#shared shared}
     *     scope when the callback fires cross-thread (an engine's persistent callback).
     * @param runtime runtime that defines the native layouts.
     */
    public ErrorCallback(FfiScope scope, Runtime runtime) {
        this.scope = scope;
        this.runtime = runtime;
        this.errorBuffer = scope.alloc(Integer.BYTES);
        this.allocators = new ErrorAllocators(runtime);
        allocators.useMemory(scope.alloc(Struct.size(allocators)).pointer());
        allocators.allocate_kernel_error.set(
            runtime.getClosureManager().getClosurePointer(
                AllocateKernelErrorFn.class, kernelCallback));
        allocators.allocate_delta_error.set(
            runtime.getClosureManager().getClosurePointer(
                AllocateDeltaErrorFn.class, deltaCallback));
    }

    /** Returns the borrowed allocator table; this callback must outlive every native use. */
    public Pointer allocators() {
        return Struct.getMemory(allocators);
    }

    Pointer captureKernel(Pointer infoPointer) {
        pendingError.remove();
        try {
            KernelErrorInfo info = new KernelErrorInfo(runtime);
            info.useMemory(infoPointer);
            int code = info.code.get();
            CommitVersions versions = code == KernelError.CommitVersionGap.discriminant()
                ? readCommitVersions(info.parameters) : null;
            return record(new CapturedKernelError(
                code, read(info.message), readDiagnostics(info.sources, null), versions));
        } catch (Throwable failure) {
            return failedCapture(failure);
        }
    }

    Pointer captureDelta(Pointer infoPointer) {
        pendingError.remove();
        try {
            DeltaErrorInfo info = new DeltaErrorInfo(runtime);
            info.useMemory(infoPointer);
            Map<String, String> parameters = readParameters(info.parameters);
            return record(new CapturedDeltaError(
                read(info.condition), readOptional(info.sql_state), parameters, read(info.message),
                readDiagnostics(info.sources, readBacktrace(info.backtrace))));
        } catch (Throwable failure) {
            return failedCapture(failure);
        }
    }

    private Map<String, String> readParameters(FfiSliceFfiStringMapEntry fields) {
        long count = fields.len.get();
        if (count < 0 || count > MAX_ERROR_PARAMETERS) {
            throw new IllegalArgumentException("Invalid error parameter count: " + count);
        }
        Map<String, String> parameters = new LinkedHashMap<>();
        FfiConverterUtils.readArray(fields.ptr.get(), count, () -> new FfiStringMapEntry(runtime),
            entry -> parameters.put(read(entry.key), read(entry.value)));
        return parameters;
    }

    private record CommitVersions(long expected, long observed) {}

    private CommitVersions readCommitVersions(FfiSliceFfiStringMapEntry fields) {
        try {
            Map<String, String> parameters = readParameters(fields);
            return new CommitVersions(
                Long.parseUnsignedLong(parameters.get("expected")),
                Long.parseUnsignedLong(parameters.get("observed")));
        } catch (IllegalArgumentException | IndexOutOfBoundsException | ArithmeticException e) {
            // The versions are supplemental. Keep the original gap code, message and sources.
            return null;
        }
    }

    private String read(KernelStringSlice value) {
        return read(value.ptr.get(), value.len.get());
    }

    private String read(Pointer pointer, long length) {
        if (length < 0 || (length > 0 && pointer == null)) {
            throw new IllegalArgumentException("Invalid error string slice");
        }
        int capped = (int) Math.min(length, MAX_ERROR_STRING_BYTES);
        byte[] bytes = new byte[capped];
        if (capped > 0) {
            pointer.get(0, bytes, 0, capped);
        }
        String value = new String(bytes, StandardCharsets.UTF_8);
        return length > capped ? value + "...<truncated from " + length + " bytes>" : value;
    }

    private String readOptional(OptionalValueKernelStringSlice value) {
        return FfiConverterUtils.isSome(value.tag.get()) ? read(value.some) : null;
    }

    private String readBacktrace(OptionalValueKernelStringSlice value) {
        try {
            return readOptional(value);
        } catch (IllegalArgumentException | IndexOutOfBoundsException invalidBacktrace) {
            return null;
        }
    }

    private Diagnostics readDiagnostics(FfiSliceKernelStringSlice sources, String backtrace) {
        try {
            int count = Math.toIntExact(sources.len.get());
            if (count == 0) {
                return new Diagnostics(List.of(), backtrace, 0);
            }
            Pointer pointer = sources.ptr.get();
            boolean truncated = count > MAX_SOURCE_MESSAGES;
            int prefixLength = truncated ? MAX_SOURCE_MESSAGES - 1 : count;
            List<String> messages = FfiConverterUtils.readArray(
                pointer, prefixLength, () -> new KernelStringSlice(runtime), this::read);
            if (truncated) {
                KernelStringSlice root = new KernelStringSlice(runtime);
                long offset = Math.multiplyExact(count - 1, Struct.size(root));
                root.useMemory(pointer.slice(offset));
                messages.add(read(root));
            }
            return new Diagnostics(messages, backtrace, count - messages.size());
        } catch (IllegalArgumentException | IndexOutOfBoundsException | ArithmeticException e) {
            // Supplemental diagnostic data must not hide the native error's classification.
            return new Diagnostics(List.of(), backtrace, 0);
        }
    }

    private Pointer record(CapturedError error) {
        pendingError.set(error);
        // Kernel treats the connector's pointer as opaque. Keep a code only for legacy fallback.
        int etype = error instanceof CapturedKernelError kernel
            ? kernel.etype() : RustKernelException.UNKNOWN_ETYPE;
        errorBuffer.putInt(0, etype);
        return errorBuffer.pointer();
    }

    private Pointer failedCapture(Throwable failure) {
        // Preserve copied diagnostics if only publishing the fallback pointer failed.
        if (pendingError.get() == null) {
            pendingError.set(new CapturedKernelError(
                RustKernelException.UNKNOWN_ETYPE,
                "<error allocation upcall failed: " + failure + ">",
                new Diagnostics(List.of(), null, 0), null));
        }
        return null;
    }

    /** Whether this thread has an unconsumed error; does not consume it. */
    public boolean hadError() {
        return pendingError.get() != null;
    }

    /** This thread's pending error type, or -1; does not consume it. */
    public int lastEtype() {
        CapturedError error = pendingError.get();
        return error instanceof CapturedKernelError kernel ? kernel.etype() : -1;
    }

    /** This thread's pending message, or null; does not consume it. */
    public String lastMessage() {
        CapturedError error = pendingError.get();
        return error != null ? error.message() : null;
    }

    /**
     * Release the native scope backing this callback's allocator table and result buffer. Call once
     * the kernel can no longer invoke this callback (e.g. after the owning engine handle is freed).
     * All native calls using the buffer must have finished. Discards any pending error on the
     * closing thread, including when scope cleanup fails; consume it before closing if needed.
     * Other threads must consume their own errors because close cannot clear their slots.
     */
    public void close() {
        try {
            scope.close();
        } finally {
            pendingError.remove();
        }
    }

    /**
     * Build this thread's native error variant and consume its copied diagnostics. If no callback
     * ran, return a Kernel error with an unavailable code. Call immediately after a failed
     * downcall, before another operation or callback close. A second lookup cannot retrieve it.
     */
    public RustException toException(String operation) {
        CapturedError error = pendingError.get();
        pendingError.remove();
        return error != null
            ? KernelErrors.withCallbackCause(error.toException(operation))
            : KernelErrors.tagError(operation, RustKernelException.UNKNOWN_ETYPE, (String) null);
    }

    private interface CapturedError {
        String message();
        RustException toException(String operation);
    }

    private record CapturedKernelError(
            int etype, String message, Diagnostics diagnostics, CommitVersions versions)
            implements CapturedError {
        @Override
        public RustKernelException toException(String operation) {
            if (versions != null) {
                return new CommitVersionGapException(operation, message, diagnostics,
                    versions.expected(), versions.observed());
            }
            return new RustKernelException(operation, etype, message, diagnostics);
        }
    }

    private record CapturedDeltaError(
            String condition, String sqlState, Map<String, String> parameters, String message,
            Diagnostics diagnostics)
            implements CapturedError {
        @Override
        public DeltaException toException(String operation) {
            return new DeltaException(
                operation, condition, sqlState, parameters, message, diagnostics);
        }
    }
}
