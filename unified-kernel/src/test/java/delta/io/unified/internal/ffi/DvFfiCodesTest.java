package delta.io.unified.internal.ffi;

import delta.io.unified.DeletionVectorDescriptor.StorageType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.junit.jupiter.api.Tag;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for the {@link DvFfiCodes} storage-type code mapping. */
@Tag("native-only")
class DvFfiCodesTest {

    @Test
    void testMapsPersistedRelative() {
        assertEquals(
            DvFfiCodes.STORAGE_TYPE_PERSISTED_RELATIVE,
            DvFfiCodes.toKernelStorageType("u"));
    }

    @Test
    void testMapsInline() {
        assertEquals(DvFfiCodes.STORAGE_TYPE_INLINE, DvFfiCodes.toKernelStorageType("i"));
    }

    @Test
    void testMapsPersistedAbsolute() {
        assertEquals(
            DvFfiCodes.STORAGE_TYPE_PERSISTED_ABSOLUTE,
            DvFfiCodes.toKernelStorageType("p"));
    }

    @Test
    void testNullRejected() {
        IllegalArgumentException e = assertThrows(
            IllegalArgumentException.class, () -> DvFfiCodes.toKernelStorageType(null));
        assertTrue(e.getMessage().contains("storageType"), () -> "unexpected: " + e.getMessage());
        assertTrue(StorageType.fromProtocolCode(null).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "U", "P", "I", "r", "x", "uu", " u", "z"})
    void testUnknownCodeRejected(String bad) {
        assertTrue(StorageType.fromProtocolCode(bad).isEmpty());
        IllegalArgumentException e = assertThrows(
            IllegalArgumentException.class, () -> DvFfiCodes.toKernelStorageType(bad));
        assertTrue(
            e.getMessage().contains("'" + bad + "'"),
            () -> "error message must include the offending code; got: " + e.getMessage());
    }
}
