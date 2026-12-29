package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.PlanResultConverter;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Tag;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link PlanResultConverter}.
 *
 * There is no convenient way to validate the converted out pointer bytes, so these tests
 * only verify the Arrow payload logic.
 */
@Tag("native-only")
class PlanResultConverterTest {

    /*
     * The single non-null {@code Binary} field the kernel's {@code CBytesIterator} assumes.
     */
    private static final Field BINARY_FIELD =
        new Field("data", FieldType.notNullable(new ArrowType.Binary()), null);

    @Test
    void bytesArrayRoundTripsSingleNonNullRow() {
        byte[] payload = "hello kernel".getBytes(StandardCharsets.UTF_8);
        ArrowArray array = PlanResultConverter.bytesToArrow(payload);
        try (BufferAllocator allocator = new RootAllocator();
             FieldVector vec = Data.importVector(
                 allocator, array, exportField(allocator, BINARY_FIELD), null)) {
            assertTrue(vec instanceof VarBinaryVector,
                "Bytes variant must export a Binary array (i32 offsets), got "
                    + vec.getClass().getSimpleName());
            VarBinaryVector binary = (VarBinaryVector) vec;
            assertEquals(1, binary.getValueCount(), "kernel requires exactly one row");
            assertFalse(binary.isNull(0), "kernel requires a non-null row");
            assertArrayEquals(payload, binary.get(0));
        }
    }

    @Test
    void bytesArrayRoundTripsEmptyPayload() {
        byte[] payload = new byte[0];
        ArrowArray array = PlanResultConverter.bytesToArrow(payload);
        try (BufferAllocator allocator = new RootAllocator();
             FieldVector vec = Data.importVector(
                 allocator, array, exportField(allocator, BINARY_FIELD), null)) {
            VarBinaryVector binary = (VarBinaryVector) vec;
            assertEquals(1, binary.getValueCount());
            assertFalse(binary.isNull(0), "an empty buffer is still a non-null row");
            assertArrayEquals(payload, binary.get(0));
        }
    }

    @Test
    void fileMetaArrayRoundTripsMultipleRows() {
        List<FileMeta> rows = List.of(
            FileMeta.newBuilder()
                .setLocation("file:///a.parquet").setLastModified(111L).setSize(100L).build(),
            FileMeta.newBuilder()
                .setLocation("file:///b.parquet").setLastModified(222L).setSize(200L).build());
        ArrowArray array = PlanResultConverter.fileMetasToArrow(rows);
        try (BufferAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = Data.importVectorSchemaRoot(
                 allocator, array, exportSchema(allocator), null)) {

            assertEquals(2, root.getRowCount());
            VarCharVector location = (VarCharVector) root.getVector("location");
            BigIntVector lastModified = (BigIntVector) root.getVector("last_modified");
            UInt8Vector size = (UInt8Vector) root.getVector("size");

            assertEquals("file:///a.parquet",
                new String(location.get(0), StandardCharsets.UTF_8));
            assertEquals(111L, lastModified.get(0));
            assertEquals(100L, size.get(0));

            assertEquals("file:///b.parquet",
                new String(location.get(1), StandardCharsets.UTF_8));
            assertEquals(222L, lastModified.get(1));
            assertEquals(200L, size.get(1));
        }
    }

    @Test
    void fileMetaArrayRejectsEmptyBatch() {
        assertThrows(IllegalArgumentException.class,
            () -> PlanResultConverter.fileMetasToArrow(List.of()));
    }

    // Helper for exporting a field as an ArrowSchema, so that it can be re-imported by these tests.
    private static ArrowSchema exportField(BufferAllocator allocator, Field field) {
        ArrowSchema schema = ArrowSchema.allocateNew(allocator);
        Data.exportField(allocator, field, null, schema);
        return schema;
    }

    // Helper for exporting the kernel's FileMeta schema as an ArrowSchema, so that it can be
    // re-imported by these tests.
    private static ArrowSchema exportSchema(BufferAllocator allocator) {
        ArrowSchema schema = ArrowSchema.allocateNew(allocator);
        Data.exportSchema(allocator, PlanResultConverter.FILE_META_SCHEMA, null, schema);
        return schema;
    }

    private static void assertField(Field field, String name, ArrowType type) {
        assertEquals(name, field.getName());
        assertEquals(type, field.getType());
        assertFalse(field.isNullable(), "field '" + name + "' must be non-nullable");
    }
}
