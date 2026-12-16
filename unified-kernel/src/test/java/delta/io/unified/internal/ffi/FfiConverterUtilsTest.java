package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.Collections;
import java.util.OptionalLong;

import delta.io.unified.internal.ffi.bindings.KernelI64Slice;
import delta.io.unified.internal.ffi.bindings.KernelStringSlice;
import delta.io.unified.internal.ffi.bindings.OptionalValueu64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FfiConverterUtilsTest {
    private static final Runtime RUNTIME = Runtime.getSystemRuntime();

    @ParameterizedTest
    @ValueSource(longs = {0, 1, Long.MAX_VALUE})
    void unsignedOptionalPreservesRepresentableValues(long version) {
        OptionalValueu64 value = new OptionalValueu64(RUNTIME);
        value.tag.set(FfiConverterUtils.OPTIONAL_SOME);
        value.some.set(version);
        assertEquals(OptionalLong.of(version),
            FfiConverterUtils.readOptionalUnsignedLong(value));
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, Long.MIN_VALUE})
    void unsignedOptionalRejectsValuesOutsideJavaLong(long version) {
        OptionalValueu64 value = new OptionalValueu64(RUNTIME);
        value.tag.set(FfiConverterUtils.OPTIONAL_SOME);
        value.some.set(version);
        assertThrows(IllegalArgumentException.class,
            () -> FfiConverterUtils.readOptionalUnsignedLong(value));
    }

    @Test
    void unsignedOptionalNoneDoesNotReadPayload() {
        OptionalValueu64 value = new OptionalValueu64(RUNTIME);
        value.tag.set(FfiConverterUtils.OPTIONAL_NONE);
        value.some.set(-1);
        assertEquals(OptionalLong.empty(), FfiConverterUtils.readOptionalUnsignedLong(value));
    }

    @Test
    void slicesRejectNullPointersWithPositiveLengths() {
        KernelStringSlice string = new KernelStringSlice(RUNTIME);
        string.ptr.set((Pointer) null);
        string.len.set(1);
        assertThrows(IllegalArgumentException.class, () -> FfiConverterUtils.readString(string));
        assertThrows(IllegalArgumentException.class, () -> FfiConverterUtils.readArray(
            null, 1, () -> new KernelStringSlice(RUNTIME), FfiConverterUtils::readString));
        KernelI64Slice longs = new KernelI64Slice(RUNTIME);
        longs.ptr.set((Pointer) null);
        longs.len.set(1);
        assertThrows(IllegalArgumentException.class, () -> FfiConverterUtils.readLongs(longs));
    }

    @Test
    void emptySlicesAllowNullPointers() {
        KernelStringSlice string = new KernelStringSlice(RUNTIME);
        string.ptr.set((Pointer) null);
        string.len.set(0);
        assertEquals("", FfiConverterUtils.readString(string));
        assertEquals(Collections.emptyList(), FfiConverterUtils.readArray(
            null, 0, () -> new KernelStringSlice(RUNTIME), FfiConverterUtils::readString));
        KernelI64Slice longs = new KernelI64Slice(RUNTIME);
        longs.ptr.set((Pointer) null);
        longs.len.set(0);
        assertArrayEquals(new long[0], FfiConverterUtils.readLongs(longs));
    }
}
