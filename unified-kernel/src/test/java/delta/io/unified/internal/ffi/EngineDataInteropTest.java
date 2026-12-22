package delta.io.unified.internal.ffi;

import java.util.List;

import delta.io.unified.helpers.arrow.ArrowFFIData;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("native-only")
class EngineDataInteropTest {
    @Test
    void nativeImportReleasesBorrowedSchema() {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        try (var allocator = new RootAllocator()) {
            try (var root = VectorSchemaRoot.create(schema, allocator)) {
                root.allocateNew();
                ((IntVector) root.getVector("id")).setSafe(0, 7);
                root.setRowCount(1);
                // Import consumes the array and only borrows the schema during the downcall.
                try (var data = EngineDataImpl.getEngineData(null,
                        ArrowFFIData.exportFfiBatch(allocator, root))) {
                    // The kernel handle owns the data until close.
                }
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }
}
