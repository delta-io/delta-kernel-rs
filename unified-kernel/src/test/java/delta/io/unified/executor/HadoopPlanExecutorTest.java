package delta.io.unified.executor;

import java.net.URI;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import delta.io.unified.CloseableIterator;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanJsonNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanParquetNode;
import io.delta.kernel.proto.schema.Schema;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HadoopPlanExecutorTest {
    @Test
    void executesScanAndAddsFilePathUsingUnifiedReaderCallback() throws Exception {
        var physicalField = field("value", simple(
            Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER));
        var filePathField = field("source", simple(
            Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING)).toBuilder()
            .putMetadata("delta.metadataSpec", Schema.MetadataValue.newBuilder()
                .setString("_file").build())
            .build();
        var requestedSchema = Schema.StructType.newBuilder()
            .addFields(physicalField)
            .addFields(filePathField)
            .build();
        var file = ScanFile.newBuilder().setMeta(FileMeta.newBuilder()
            .setLocation("borrowed:///table/part-000.parquet")
            .setSize(1)
            .setLastModified(2))
            .build();
        var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder().setOp(Operator.newBuilder()
            .setScanJson(ScanJsonNode.newBuilder()
                .setSchema(requestedSchema)
                .addFiles(file))))
            .build();
        var readerClosed = new AtomicBoolean();
        try (var fileSystem = fileSystem(); var allocator = new RootAllocator()) {
            var executor = new HadoopPlanExecutor(fileSystem, allocator,
                new HadoopPlanExecutor.ScanFileReader() {
                    @Override
                    public CloseableIterator<VectorSchemaRoot> readJson(
                            ScanFile requestedFile,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        assertEquals(file, requestedFile);
                        assertEquals(1, schema.getFieldsCount());
                        assertEquals("value", schema.getFields(0).getName());
                        assertSame(allocator, batchAllocator);
                        var arrowSchema = new org.apache.arrow.vector.types.pojo.Schema(List.of(
                            new Field("value",
                                FieldType.nullable(new ArrowType.Int(32, true)), List.of())));
                        var root = VectorSchemaRoot.create(arrowSchema, batchAllocator);
                        root.allocateNew();
                        ((IntVector) root.getVector(0)).setSafe(0, 37);
                        root.setRowCount(1);
                        Iterator<VectorSchemaRoot> roots = List.of(root).iterator();
                        return new CloseableIterator<>() {
                            @Override
                            public boolean hasNext() {
                                return roots.hasNext();
                            }

                            @Override
                            public VectorSchemaRoot next() {
                                return roots.next();
                            }

                            @Override
                            public void close() {
                                readerClosed.set(true);
                            }
                        };
                    }

                    @Override
                    public CloseableIterator<VectorSchemaRoot> readParquet(
                            ScanFile requestedFile,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        throw new AssertionError("JSON scan should use the JSON reader");
                    }
                });

            try (var rows = executor.executeQuery(plan); var output = rows.next()) {
                assertEquals(37, ((IntVector) output.getVector(0)).get(0));
                assertEquals("borrowed:///table/part-000.parquet",
                    ((VarCharVector) output.getVector(1)).getObject(0).toString());
                assertFalse(rows.hasNext());
                assertTrue(readerClosed.get());
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void parquetScanUsesParquetCallback() throws Exception {
        var requestedSchema = Schema.StructType.newBuilder().addFields(field("value",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER))).build();
        var plan = scanPlan(requestedSchema, true);
        var readerClosed = new AtomicBoolean();
        try (var fileSystem = fileSystem(); var allocator = new RootAllocator()) {
            var executor = new HadoopPlanExecutor(fileSystem, allocator,
                new HadoopPlanExecutor.ScanFileReader() {
                    @Override
                    public CloseableIterator<VectorSchemaRoot> readJson(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        throw new AssertionError("Parquet scan should use the Parquet reader");
                    }

                    @Override
                    public CloseableIterator<VectorSchemaRoot> readParquet(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        return singleBatch(batchAllocator, 73, readerClosed);
                    }
                });

            try (var rows = executor.executeQuery(plan); var output = rows.next()) {
                assertEquals(73, ((IntVector) output.getVector(0)).get(0));
                assertFalse(rows.hasNext());
                assertTrue(readerClosed.get());
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void readerFailureClosesCallbackIterator() throws Exception {
        var requestedSchema = Schema.StructType.newBuilder().addFields(field("value",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER))).build();
        var plan = scanPlan(requestedSchema, false);
        var readerClosed = new AtomicBoolean();
        try (var fileSystem = fileSystem(); var allocator = new RootAllocator()) {
            var executor = new HadoopPlanExecutor(fileSystem, allocator,
                new HadoopPlanExecutor.ScanFileReader() {
                    @Override
                    public CloseableIterator<VectorSchemaRoot> readJson(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        return new CloseableIterator<>() {
                            @Override
                            public boolean hasNext() {
                                return true;
                            }

                            @Override
                            public VectorSchemaRoot next() {
                                throw new IllegalStateException("scan failed");
                            }

                            @Override
                            public void close() {
                                readerClosed.set(true);
                            }
                        };
                    }

                    @Override
                    public CloseableIterator<VectorSchemaRoot> readParquet(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        throw new AssertionError("JSON scan should use the JSON reader");
                    }
                });

            try (var rows = executor.executeQuery(plan)) {
                var failure = assertThrows(IllegalStateException.class, rows::next);
                assertEquals("scan failed", failure.getMessage());
                assertTrue(readerClosed.get());
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void rejectsUnsupportedPlanBeforeCallingReader() throws Exception {
        try (var fileSystem = fileSystem(); var allocator = new RootAllocator()) {
            var executor = new HadoopPlanExecutor(fileSystem, allocator,
                new HadoopPlanExecutor.ScanFileReader() {
                    @Override
                    public CloseableIterator<VectorSchemaRoot> readJson(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        throw new AssertionError("Unsupported plan must not invoke the reader");
                    }

                    @Override
                    public CloseableIterator<VectorSchemaRoot> readParquet(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        throw new AssertionError("Unsupported plan must not invoke the reader");
                    }
                });

            assertThrows(UnsupportedOperationException.class,
                () -> executor.executeQuery(Plan.getDefaultInstance()));
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void rejectsNonStringFilePathMetadataBeforeCallingReader() throws Exception {
        var invalidField = field("source", simple(
            Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER)).toBuilder()
            .putMetadata("delta.metadataSpec", Schema.MetadataValue.newBuilder()
                .setString("_file").build())
            .build();
        var requestedSchema = Schema.StructType.newBuilder().addFields(invalidField).build();
        try (var fileSystem = fileSystem(); var allocator = new RootAllocator()) {
            var executor = new HadoopPlanExecutor(fileSystem, allocator,
                new HadoopPlanExecutor.ScanFileReader() {
                    @Override
                    public CloseableIterator<VectorSchemaRoot> readJson(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        throw new AssertionError("Invalid schema must not invoke the reader");
                    }

                    @Override
                    public CloseableIterator<VectorSchemaRoot> readParquet(
                            ScanFile file,
                            Schema.StructType schema,
                            BufferAllocator batchAllocator) {
                        throw new AssertionError("Invalid schema must not invoke the reader");
                    }
                });

            var failure = assertThrows(UnsupportedOperationException.class,
                () -> executor.executeQuery(scanPlan(requestedSchema, false)));
            assertEquals("File path metadata column must have string type", failure.getMessage());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static Plan scanPlan(Schema.StructType schema, boolean parquet) {
        var file = ScanFile.newBuilder().setMeta(FileMeta.newBuilder()
            .setLocation("borrowed:///table/part-000.parquet")
            .setSize(1)
            .setLastModified(2))
            .build();
        var op = Operator.newBuilder().setScanJson(ScanJsonNode.newBuilder()
            .setSchema(schema).addFiles(file));
        if (parquet) {
            op = Operator.newBuilder().setScanParquet(ScanParquetNode.newBuilder()
                .setSchema(schema).addFiles(file));
        }
        return Plan.newBuilder().addNodes(PlanNode.newBuilder().setOp(op)).build();
    }

    private static CloseableIterator<VectorSchemaRoot> singleBatch(
            BufferAllocator allocator,
            int value,
            AtomicBoolean readerClosed) {
        var arrowSchema = new org.apache.arrow.vector.types.pojo.Schema(List.of(new Field("value",
            FieldType.nullable(new ArrowType.Int(32, true)), List.of())));
        var root = VectorSchemaRoot.create(arrowSchema, allocator);
        root.allocateNew();
        ((IntVector) root.getVector(0)).setSafe(0, value);
        root.setRowCount(1);
        Iterator<VectorSchemaRoot> roots = List.of(root).iterator();
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return roots.hasNext();
            }

            @Override
            public VectorSchemaRoot next() {
                return roots.next();
            }

            @Override
            public void close() {
                readerClosed.set(true);
            }
        };
    }

    private static RawLocalFileSystem fileSystem() throws Exception {
        var fs = new RawLocalFileSystem();
        fs.initialize(URI.create("file:///"), new Configuration());
        return fs;
    }

    private static Schema.StructField field(String name, Schema.DataType type) {
        return Schema.StructField.newBuilder().setName(name).setNullable(true)
            .setDataType(type).build();
    }

    private static Schema.DataType simple(Schema.SimplePrimitiveType type) {
        return Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
            .setSimple(type)).build();
    }
}
