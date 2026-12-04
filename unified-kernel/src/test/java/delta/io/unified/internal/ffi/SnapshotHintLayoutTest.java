package delta.io.unified.internal.ffi;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;
import org.junit.jupiter.api.Test;
import delta.io.unified.internal.ffi.bindings.FfiAdd;
import delta.io.unified.internal.ffi.bindings.FfiDeletionVectorDescriptor;
import delta.io.unified.internal.ffi.bindings.FfiNullableStringMapEntry;
import delta.io.unified.internal.ffi.bindings.OptionalValuei32;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiNullableStringMap;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SnapshotHintLayoutTest {
    private static final Runtime RUNTIME = Runtime.getSystemRuntime();

    @Test
    void addLayoutMatchesExportAbi() {
        FfiAdd add = new FfiAdd(RUNTIME);
        assertEquals(168, Struct.size(add));
        add.stats.tag.set(1);
        add.tags.tag.set(1);
        add.base_row_id.some.set(123);
        add.clustering_provider.tag.set(1);
        assertEquals(1, Struct.getMemory(add).getInt(56));
        assertEquals(1, Struct.getMemory(add).getInt(80));
        assertEquals(123, Struct.getMemory(add).getLongLong(120));
        assertEquals(1, Struct.getMemory(add).getInt(144));
    }

    @Test
    void deletionVectorLayoutMatchesExportAbi() {
        FfiDeletionVectorDescriptor dv = new FfiDeletionVectorDescriptor(RUNTIME);
        assertEquals(48, Struct.size(dv));
        dv.path_or_inline_dv.len.set(42);
        dv.offset.some.set(7);
        dv.size_in_bytes.set(100);
        dv.cardinality.set(99);
        assertEquals(42, Struct.getMemory(dv).getLongLong(16));
        assertEquals(7, Struct.getMemory(dv).getInt(28));
        assertEquals(100, Struct.getMemory(dv).getInt(32));
        assertEquals(99, Struct.getMemory(dv).getLongLong(40));
    }

    @Test
    void nullableMapAndOptionalLayoutsMatchExportAbi() {
        FfiNullableStringMapEntry entry = new FfiNullableStringMapEntry(RUNTIME);
        assertEquals(40, Struct.size(entry));
        entry.value.tag.set(1);
        assertEquals(1, Struct.getMemory(entry).getInt(16));
        assertEquals(8, Struct.size(new OptionalValuei32(RUNTIME)));
        OptionalValueFfiNullableStringMap map = new OptionalValueFfiNullableStringMap(RUNTIME);
        assertEquals(24, Struct.size(map));
        map.some.len.set(17);
        assertEquals(17, Struct.getMemory(map).getLongLong(16));
    }
}
