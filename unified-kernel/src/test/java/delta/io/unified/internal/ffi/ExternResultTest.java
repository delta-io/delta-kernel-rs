package delta.io.unified.internal.ffi;

import jnr.ffi.Memory;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.internal.ffi.bindings.KernelErrorInfo;
import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import delta.io.unified.internal.ffi.bindings.ExternResultFfiCommitAt;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedSnapshot;
import delta.io.unified.internal.ffi.bindings.ExternResultNullableCvoid;
import delta.io.unified.internal.ffi.bindings.ExternResultUsize;
import delta.io.unified.internal.ffi.bindings.ExternResulti64;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import org.junit.jupiter.api.Tag;

@Tag("native-only")
class ExternResultTest {

    private final Runtime runtime = FfiRuntime.runtime();

    @Test
    void pointerResultDecodesOkAndErrorVariants() {
        ExternResultHandleSharedSnapshot result =
            new ExternResultHandleSharedSnapshot(runtime);
        Pointer value = Memory.allocateDirect(runtime, 8);
        result.tag.set(ExternResult.TAG_OK);
        result.body.set(value);

        Pointer decoded = KernelErrors.unwrap("snapshot", result);
        assertEquals(value.address(), decoded.address());

        Pointer error = errorWithEtype(6);
        result.tag.set(ExternResult.TAG_ERR);
        result.body.set(error);
        RustKernelException failure = assertThrows(
            RustKernelException.class, () -> KernelErrors.unwrap("snapshot", result));
        assertEquals("snapshot", failure.op());
        assertEquals(6, failure.etype());
    }

    @Test
    void pointerResultDecodesNullOk() {
        ExternResultHandleSharedSnapshot result =
            new ExternResultHandleSharedSnapshot(runtime);
        result.tag.set(ExternResult.TAG_OK);
        result.body.set((Pointer) null);

        assertNull(KernelErrors.unwrap("snapshot", result));
    }

    @Test
    void scalarResultDecodesOkAndErrorVariants() {
        ExternResulti64 result = new ExternResulti64(runtime);
        result.tag.set(ExternResult.TAG_OK);
        result.body.set(42L);
        assertEquals(42L, KernelErrors.unwrap("version", result));

        Pointer error = errorWithEtype(15);
        result.tag.set(ExternResult.TAG_ERR);
        result.body.set(error.address());
        RustKernelException failure = assertThrows(
            RustKernelException.class, () -> KernelErrors.unwrap("version", result));
        assertEquals(15, failure.etype());
    }

    @Test
    void boolResultDecodesOkAndErrorVariants() {
        ExternResultBool result = new ExternResultBool(runtime);
        result.tag.set(ExternResult.TAG_OK);
        result.body.set(0x100L);
        assertFalse(KernelErrors.unwrap("next", result));
        result.body.set(0x101L);
        assertTrue(KernelErrors.unwrap("next", result));

        Pointer error = errorWithEtype(6);
        result.tag.set(ExternResult.TAG_ERR);
        result.body.set(error.address());
        RustKernelException failure = assertThrows(
            RustKernelException.class, () -> KernelErrors.unwrap("next", result));
        assertEquals(6, failure.etype());
    }

    @Test
    void nullablePointerResultDecodesNullOk() {
        ExternResultNullableCvoid result = new ExternResultNullableCvoid(runtime);
        result.tag.set(ExternResult.TAG_OK);
        result.body.set((Pointer) null);
        assertNull(KernelErrors.unwrap("metadata", result));
    }

    @Test
    void usizeResultDecodesOkAndErrorVariants() {
        ExternResultUsize result = new ExternResultUsize(runtime);
        result.tag.set(ExternResult.TAG_OK);
        result.body.set(42L);
        assertEquals(42L, KernelErrors.unwrap("visit_field", result));

        Pointer error = errorWithEtype(6);
        result.tag.set(ExternResult.TAG_ERR);
        result.body.set(error.address());
        RustKernelException failure = assertThrows(
            RustKernelException.class, () -> KernelErrors.unwrap("visit_field", result));
        assertEquals(6, failure.etype());
    }

    @Test
    void compoundResultDecodesBothFields() {
        ExternResultFfiCommitAt result = new ExternResultFfiCommitAt(runtime);
        result.tag.set(ExternResult.TAG_OK);
        result.version.set(12L);
        result.timestamp.set(34L);

        ExternResultFfiCommitAt.CommitAt decoded =
            KernelErrors.unwrap("latest_version_as_of", result);
        assertEquals(12L, decoded.version());
        assertEquals(34L, decoded.timestamp());
    }

    @Test
    void callbackDecoderKeepsTheKernelMessageAndEtype() {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ErrorCallback callback = new ErrorCallback(scope, runtime);
            ScopedPointer message = (ScopedPointer) scope.allocUtf8("read failed");
            KernelErrorInfo info = new KernelErrorInfo(runtime);
            info.code.set(6);
            info.message.ptr.set(message.pointer());
            info.message.len.set(message.size());
            Pointer error = callback.captureKernel(Struct.getMemory(info));
            ExternResultHandleSharedSnapshot result =
                new ExternResultHandleSharedSnapshot(runtime);
            result.tag.set(ExternResult.TAG_ERR);
            result.body.set(error);

            RustKernelException failure = assertThrows(
                RustKernelException.class,
                () -> KernelErrors.unwrap("snapshot", result, callback));
            assertEquals(6, failure.etype());
            assertEquals("read failed", failure.getMessage());
        }
    }

    @Test
    void callbackDecoderFallsBackToTheResultEtype() {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ErrorCallback callback = new ErrorCallback(scope, runtime);
            ExternResultHandleSharedSnapshot result =
                new ExternResultHandleSharedSnapshot(runtime);
            result.tag.set(ExternResult.TAG_ERR);
            result.body.set(errorWithEtype(8));

            RustKernelException failure = assertThrows(
                RustKernelException.class,
                () -> KernelErrors.unwrap("snapshot", result, callback));
            assertEquals(8, failure.etype());
        }
    }

    @Test
    void typedStructsPreserveTheNativeLayouts() {
        assertEquals(16, Struct.size(new ExternResultHandleSharedSnapshot(runtime)));
        assertEquals(16, Struct.size(new ExternResulti64(runtime)));
        assertEquals(16, Struct.size(new ExternResultBool(runtime)));
        assertEquals(16, Struct.size(new ExternResultUsize(runtime)));
        assertEquals(24, Struct.size(new ExternResultFfiCommitAt(runtime)));
    }

    private Pointer errorWithEtype(int etype) {
        Pointer error = Memory.allocateDirect(runtime, Integer.BYTES);
        error.putInt(0, etype);
        return error;
    }
}
