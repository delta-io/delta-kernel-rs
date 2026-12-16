package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ExternResult;
import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.FfiStrings;
import delta.io.unified.internal.ffi.UpcallGuard;

import delta.io.unified.internal.ffi.EngineErrorSource;
import io.delta.kernel.proto.operation.OperationOuterClass.Operation;
import delta.io.unified.schema.StructType;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;

import delta.io.unified.internal.ffi.bindings.AllocateStringFn;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultArrowResultPtr;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedScanMetadataIterator;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScanPlanResult;

import com.google.protobuf.CodedInputStream;
import com.kenai.jffi.MemoryIO;

/**
 * Static downcall wrappers for the kernel's {@code SharedScan} read API
 * surface used by the FFI backend.
 *
 * <p>Each wrapper handles the {@code ExternResult} struct allocation, tag
 * check, and (for visitor-driven calls) the {@link UpcallGuard}. The caller
 * supplies the raw kernel handles and consumes a typed result.
 */
public final class ScanFFI {

    private ScanFFI() {}

    /**
     * Drive {@code scan_table_root}: the kernel calls back with the URI as a
     * string slice through {@link AllocateStringFn}; we capture the bytes and
     * discard the kernel's surrounding return value.
     */
    public static String tableRoot(Pointer scanHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        String[] captured = new String[1];
        UpcallGuard guard = new UpcallGuard();
        AllocateStringFn cb = (ptr, len) -> guard.runWith(() -> {
            captured[0] = FfiStrings.readUtf8(ptr, len);
            return (Pointer) null;  // discard kernel's surrounding return value
        }, null);
        guard.invoke("scan_table_root",
            () -> lib.scan_table_root(scanHandle, cb), cb);
        if (captured[0] == null) {
            throw new IllegalStateException(
                "scan_table_root did not invoke AllocateStringFn callback");
        }
        return captured[0];
    }

    /**
     * Acquire the scan's logical-schema handle and walk it. Frees the handle
     * before returning.
     */
    public static StructType walkLogicalSchema(Pointer scanHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Pointer h = lib.scan_logical_schema(scanHandle);
        try {
            return SchemaWalk.walkSchema(h, lib);
        } finally {
            lib.free_schema(h);
        }
    }

    /**
     * Acquire the scan's physical-schema handle and walk it. Frees the handle
     * before returning.
     */
    public static StructType walkPhysicalSchema(Pointer scanHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Pointer h = lib.scan_physical_schema(scanHandle);
        try {
            return SchemaWalk.walkSchema(h, lib);
        } finally {
            lib.free_schema(h);
        }
    }

    /**
     * Initialize the kernel's scan-metadata iterator. Caller owns the returned
     * handle and must release it via {@code free_scan_metadata_iter}.
     */
    public static Pointer scanMetadataIterInit(
            EngineErrorSource engine, Pointer engineHandle, Pointer scanHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleSharedScanMetadataIterator res =
            new ExternResultHandleSharedScanMetadataIterator(runtime);
        lib.kernel_scan_metadata_iter_init(engineHandle, scanHandle, res);
        return KernelErrors.unwrapEngineHandleResult("scan_metadata_iter_init", engine, res);
    }

    /**
     * Pull the next batch from {@code iterHandle}.
     *
     * @return raw {@code *mut ScanMetadataArrowResult} pointer (caller frees via
     *     {@code free_scan_metadata_arrow_result} after consuming the buffers),
     *     or {@code null} (and a NULL or zero-address pointer) when the
     *     iterator is exhausted.
     */
    public static Pointer scanMetadataNextArrow(
            Pointer iterHandle, EngineErrorSource engine, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultArrowResultPtr res = new ExternResultArrowResultPtr(runtime);
        lib.kernel_scan_metadata_next_arrow(iterHandle, engineHandle, res);
        return KernelErrors.unwrapEngineResult("scan_metadata_next_arrow", engine, res);
    }

    /**
     * Build the declarative metadata-scan plan for {@code scanHandle} and parse the returned
     * {@link Operation}, or return {@link Optional#empty()} when the scan statically skips all
     * files (kernel {@code OptionalValue::None}).
     *
     * <p>The plan bytes live in a kernel-owned buffer; this method parses them directly from the
     * native memory and always releases the buffer via {@code kernel_free_kernel_bytes} before
     * returning.
     */
    public static Optional<Operation> scanDeclarativeMetadataPlan(
            Pointer engineHandle, Pointer scanHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ErrorCallback errorCb = new ErrorCallback(scope, runtime);
            ScanPlanResult res = new ScanPlanResult(runtime);
            lib.kernel_scan_declarative_metadata_plan(scanHandle, engineHandle, res);
            if (res.resultTag.intValue() != ScanPlanResult.RESULT_TAG_OK) {
                throw KernelErrors.tagError(
                    "scan_declarative_metadata_plan",
                    KernelErrors.readEtype(res.ptr.get()),
                    res.resultTag.intValue(),
                    errorCb);
            }
            if (res.optionalTag.intValue() == ScanPlanResult.OPTIONAL_NONE) {
                return Optional.empty();
            }
            long len = res.len.longValue();
            Pointer owned = res.ptr.get();
            try {
                if (len < 0 || len > Integer.MAX_VALUE) {
                    throw new IllegalStateException(
                        "scan_declarative_metadata_plan returned an out-of-range plan length: "
                            + len);
                }
                int n = (int) len;
                if (n == 0) {
                    return Optional.of(Operation.getDefaultInstance());
                }
                ByteBuffer buffer = MemoryIO.getInstance().newDirectByteBuffer(owned.address(), n);
                return Optional.of(OperationParser.parse(CodedInputStream.newInstance(buffer)));
            } catch (IOException e) {
                throw new IllegalStateException(
                    "scan_declarative_metadata_plan returned invalid Operation bytes", e);
            } finally {
                lib.kernel_free_kernel_bytes(owned, len);
            }
        }
    }
}
