package delta.io.unified.executor;

import java.net.URI;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import delta.io.unified.CloseableIterator;
import delta.io.unified.executor.HadoopPlanExecutor.ScanFileBatch;
import delta.io.unified.executor.HadoopPlanExecutor.ScanFileReader;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanParquetNode;
import io.delta.kernel.proto.schema.Schema;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GroupedParquetReaderTest {
    private static final ScanFile FIRST = file("file:///table/a.parquet");
    private static final ScanFile SECOND = file("file:///table/b.parquet");

    @Test
    void groupedReadIsLazyAndTagsEachBatch() throws Exception {
        var opens = new AtomicInteger();
        var pulls = new AtomicInteger();
        var closes = new AtomicInteger();
        var batchSources = List.of(FIRST, FIRST, SECOND, SECOND);
        try (var fs = fileSystem(); var allocator = new RootAllocator()) {
            ScanFileReader reader = new ScanFileReader() {
                @Override
                public CloseableIterator<VectorSchemaRoot> readJson(
                        ScanFile file, Schema.StructType schema, BufferAllocator alloc) {
                    throw new AssertionError();
                }

                @Override
                public CloseableIterator<VectorSchemaRoot> readParquet(
                        ScanFile file, Schema.StructType schema, BufferAllocator alloc) {
                    throw new AssertionError("expected grouped read");
                }

                @Override
                public CloseableIterator<ScanFileBatch> readParquetFiles(
                        List<ScanFile> files, Schema.StructType schema, BufferAllocator alloc) {
                    opens.incrementAndGet();
                    assertEquals(List.of(FIRST, SECOND), files);
                    assertEquals(0, schema.getFieldsCount());
                    return new CloseableIterator<>() {
                        private int index;
                        @Override public boolean hasNext() { return index < batchSources.size(); }
                        @Override public ScanFileBatch next() {
                            pulls.incrementAndGet();
                            return new ScanFileBatch(batchSources.get(index++), emptyBatch(alloc));
                        }
                        @Override public void close() { closes.incrementAndGet(); }
                    };
                }
            };
            var executor = new HadoopPlanExecutor(fs, allocator, reader);
            try (var batches = executor.executeQuery(filePathOnlyScanPlan())) {
                assertEquals(0, opens.get());
                assertTrue(batches.hasNext());
                assertEquals(1, opens.get());
                assertEquals(0, pulls.get());
                for (int index = 0; index < batchSources.size(); index++) {
                    try (var batch = batches.next()) {
                        assertEquals(batchSources.get(index).getMeta().getLocation(), path(batch));
                    }
                    assertEquals(index + 1, pulls.get());
                }
                assertFalse(batches.hasNext());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void defaultFallbackReadsOneFileAtATimeAndClosesEarly() throws Exception {
        var opens = new AtomicInteger();
        var closes = new AtomicInteger();
        try (var fs = fileSystem(); var allocator = new RootAllocator()) {
            ScanFileReader reader = new ScanFileReader() {
                @Override public CloseableIterator<VectorSchemaRoot> readJson(
                        ScanFile file, Schema.StructType schema, BufferAllocator alloc) {
                    throw new AssertionError();
                }
                @Override public CloseableIterator<VectorSchemaRoot> readParquet(
                        ScanFile file, Schema.StructType schema, BufferAllocator alloc) {
                    opens.incrementAndGet();
                    return new CloseableIterator<>() {
                        private boolean available = true;
                        @Override public boolean hasNext() { return available; }
                        @Override public VectorSchemaRoot next() {
                            available = false;
                            return emptyBatch(alloc);
                        }
                        @Override public void close() { closes.incrementAndGet(); }
                    };
                }
            };
            var executor = new HadoopPlanExecutor(fs, allocator, reader);
            try (var batches = executor.executeQuery(filePathOnlyScanPlan())) {
                try (var batch = batches.next()) {
                    assertEquals(FIRST.getMeta().getLocation(), path(batch));
                }
                assertEquals(1, opens.get());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void outOfOrderBatchIsClosedAndReaderClosed() throws Exception {
        var closes = new AtomicInteger();
        try (var fs = fileSystem(); var allocator = new RootAllocator()) {
            ScanFileReader reader = new ScanFileReader() {
                @Override public CloseableIterator<VectorSchemaRoot> readJson(
                        ScanFile file, Schema.StructType schema, BufferAllocator alloc) {
                    throw new AssertionError();
                }
                @Override public CloseableIterator<VectorSchemaRoot> readParquet(
                        ScanFile file, Schema.StructType schema, BufferAllocator alloc) {
                    throw new AssertionError();
                }
                @Override public CloseableIterator<ScanFileBatch> readParquetFiles(
                        List<ScanFile> files, Schema.StructType schema, BufferAllocator alloc) {
                    return new CloseableIterator<>() {
                        private int index;
                        @Override public boolean hasNext() { return index < 2; }
                        @Override public ScanFileBatch next() {
                            return new ScanFileBatch(
                                index++ == 0 ? SECOND : FIRST, emptyBatch(alloc));
                        }
                        @Override public void close() { closes.incrementAndGet(); }
                    };
                }
            };
            var executor = new HadoopPlanExecutor(fs, allocator, reader);
            try (var batches = executor.executeQuery(filePathOnlyScanPlan())) {
                try (var batch = batches.next()) {
                    assertEquals(SECOND.getMeta().getLocation(), path(batch));
                }
                var failure = assertThrows(IllegalStateException.class, batches::next);
                assertEquals("Scan reader returned a file out of input order or not in the scan",
                    failure.getMessage());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static ScanFile file(String path) {
        return ScanFile.newBuilder().setMeta(FileMeta.newBuilder().setLocation(path)).build();
    }

    private static Plan filePathOnlyScanPlan() {
        var field = Schema.StructField.newBuilder().setName("source").setNullable(false)
            .setDataType(Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
                .setSimple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING)))
            .putMetadata("delta.metadataSpec", Schema.MetadataValue.newBuilder()
                .setString("_file").build());
        var scan = ScanParquetNode.newBuilder().setSchema(
            Schema.StructType.newBuilder().addFields(field)).addFiles(FIRST).addFiles(SECOND);
        return Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanParquet(scan))).build();
    }

    private static VectorSchemaRoot emptyBatch(BufferAllocator allocator) {
        var root = VectorSchemaRoot.create(
            new org.apache.arrow.vector.types.pojo.Schema(List.of()), allocator);
        root.setRowCount(1);
        return root;
    }

    private static String path(VectorSchemaRoot batch) {
        return ((VarCharVector) batch.getVector(0)).getObject(0).toString();
    }

    private static RawLocalFileSystem fileSystem() throws Exception {
        var fs = new RawLocalFileSystem();
        fs.initialize(URI.create("file:///"), new Configuration());
        return fs;
    }
}
