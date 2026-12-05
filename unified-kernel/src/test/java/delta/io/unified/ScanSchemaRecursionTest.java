package delta.io.unified;

import com.google.protobuf.InvalidProtocolBufferException;
import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.KernelError;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructType;
import io.delta.kernel.proto.operation.OperationOuterClass.Operation;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.StructVector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class ScanSchemaRecursionTest {
    private static final int RUST_JSON_RECURSION_LIMIT = 1000;
    // Depth D adds 3D+4 JSON containers; the decoder permits at most limit - 1 containers.
    private static final int MAX_RUST_SCHEMA_DEPTH = (RUST_JSON_RECURSION_LIMIT - 1 - 4) / 3;

    @TempDir Path directory;

    private enum Mode {
        JSON_ONLY, ALL_STRUCT, ALL, ALL_STRUCT_WITH_EXTRA_INDEXED;

        StatsOptions options(List<String> leafPath) {
            return switch (this) {
                case JSON_ONLY -> StatsOptions.jsonOnly();
                case ALL_STRUCT -> StatsOptions.allStruct();
                case ALL -> StatsOptions.all();
                case ALL_STRUCT_WITH_EXTRA_INDEXED ->
                    StatsOptions.allStructWithExtraIndexed(List.of(leafPath));
            };
        }

        boolean structuredStats() {
            return this != JSON_ONLY;
        }

        boolean nestedStats(int indexedColumns) {
            // The nested leaf follows id, so indexing more than one leaf includes it.
            // Extra-indexed paths include it even when the table indexes only id.
            return structuredStats()
                && (indexedColumns > 1 || this == ALL_STRUCT_WITH_EXTRA_INDEXED);
        }
    }

    private static Stream<Arguments> nestedScans() {
        // 27/28 and 41/42 bracket the default Protobuf and serde_json limits;
        // 61 is the deepest structured-stat leaf Arrow Java can import in this fixture.
        return Stream.of(27, 28, 41, 42, 61).flatMap(depth -> Stream.of(
            Arguments.of(depth, Mode.JSON_ONLY, 32),
            Arguments.of(depth, Mode.ALL_STRUCT, 32),
            // Keep both public constructors covered; this fixture checks JSON pass-through.
            Arguments.of(depth, Mode.ALL, 32),
            Arguments.of(depth, Mode.ALL_STRUCT_WITH_EXTRA_INDEXED, 32),
            Arguments.of(depth, Mode.ALL_STRUCT, 1),
            Arguments.of(depth, Mode.ALL_STRUCT_WITH_EXTRA_INDEXED, 1)));
    }

    private static Stream<Arguments> scansWithoutNestedStats() {
        return Stream.of(
            Arguments.of(100, Mode.JSON_ONLY, 32),
            Arguments.of(100, Mode.ALL_STRUCT, 1));
    }

    @ParameterizedTest(name = "depth={0}, stats={1}, indexedColumns={2}")
    @MethodSource({"nestedScans", "scansWithoutNestedStats"})
    void nestedSchemasSurviveSnapshotPlanAndMetadataScan(
            int depth, Mode mode, int indexedColumns) throws Exception {
        // Given a nested table schema and the requested stats mode.
        List<String> leafPath = leafPath(depth);
        String table = createTable(depth, indexedColumns);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table);
             ScanBuilder builder = snapshot.scanBuilder();
             Scan scan = builder.withStats(mode.options(leafPath)).build()) {
            // When the snapshot schema and native scan plan are decoded.
            StructType schema = snapshot.schema();
            Operation operation = scan.declarativeMetadataPlan(engine).orElseThrow();

            // Then the leaf type, plan, and selected metadata row survive.
            assertLeafType(schema, leafPath);
            assertTrue(operation.getQueryPlan().getNodesCount() > 0);
            assertMetadata(scan, mode, indexedColumns, leafPath);
        }
    }

    @ParameterizedTest(name = "depth={0}")
    @ValueSource(ints = {28, 42})
    void nestedStatsPlansRequireRaisedProtobufLimit(int depth) throws Exception {
        // Given a scan plan with deeply nested structured stats.
        String table = createTable(depth, 32);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table);
             ScanBuilder builder = snapshot.scanBuilder();
             Scan scan = builder.withStats(StatsOptions.allStruct()).build()) {
            // When the production decoder reads the native plan with its raised limit.
            Operation operation = scan.declarativeMetadataPlan(engine).orElseThrow();

            // Then parsing that plan with Protobuf's default limit fails.
            InvalidProtocolBufferException error = assertThrows(
                InvalidProtocolBufferException.class,
                () -> Operation.parseFrom(operation.toByteArray()));
            assertTrue(error.getMessage().contains("too many levels of nesting"),
                () -> "Unexpected Protobuf error: " + error.getMessage());
        }
    }

    private static Stream<Arguments> structuredStatsModes() {
        return Stream.of(
            Arguments.of(Mode.ALL_STRUCT, 32),
            Arguments.of(Mode.ALL, 32),
            Arguments.of(Mode.ALL_STRUCT_WITH_EXTRA_INDEXED, 32),
            Arguments.of(Mode.ALL_STRUCT_WITH_EXTRA_INDEXED, 1));
    }

    @ParameterizedTest(name = "stats={0}, indexedColumns={1}")
    @MethodSource("structuredStatsModes")
    void structuredStatsBeyondArrowImportLimitAreRejected(Mode mode, int indexedColumns)
            throws Exception {
        // Given a leaf at Arrow import level 65: batch 0, stats_parsed 1, minValues 2,
        // nested 3, then 62 schema levels. Arrow Java permits levels 0 through 64.
        String table = createTable(62, indexedColumns);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table);
             ScanBuilder builder = snapshot.scanBuilder();
             Scan scan = builder.withStats(mode.options(leafPath(62))).build();
             CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
            // When the first batch is prefetched, its schema is imported into Arrow Java.
            IllegalStateException error = assertThrows(
                IllegalStateException.class, batches::hasNext);

            // Then Arrow's separate import cap rejects the structured stats.
            assertEquals("Recursion level in ArrowSchema struct exceeded", error.getMessage());
        }
    }

    @Test
    void schemaAtRustJsonRecursionLimitLoads() throws Exception {
        // Given a schema at the finite Rust JSON boundary.
        String table = createTable(MAX_RUST_SCHEMA_DEPTH, 1);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            // When the schema is decoded without planning or importing Arrow metadata.
            StructType schema = snapshot.schema();

            // Then the deepest leaf retains its type.
            assertLeafType(schema, leafPath(MAX_RUST_SCHEMA_DEPTH));
        }
    }

    @Test
    void schemaBeyondRustJsonRecursionLimitIsRejected() throws Exception {
        // Given one more nested level than Rust's JSON budget permits.
        String table = createTable(MAX_RUST_SCHEMA_DEPTH + 1, 1);
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            // When the snapshot schema is decoded.
            RustKernelException error = assertThrows(RustKernelException.class, () -> {
                try (Snapshot snapshot = Snapshot.load(engine, table)) {
                    snapshot.schema();
                }
            });

            // Then the finite budget returns the native schema error.
            assertEquals(KernelError.SchemaError, error.kind());
            assertEquals("Schema error: Table schema is too deeply nested: decoding "
                + "metaData.schemaString reached the JSON recursion limit of "
                + RUST_JSON_RECURSION_LIMIT,
                error.getMessage());
        }
    }

    private static void assertMetadata(
            Scan scan, Mode mode, int indexedColumns, List<String> leafPath) {
        int rows = 0;
        try (CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
            while (batches.hasNext()) {
                ScanMetadataBatch batch = batches.next();
                boolean[] selection = batch.selection().orElse(null);
                for (int row = 0; row < batch.data().getRowCount(); row++) {
                    if (selection != null && !selection[row]) continue;
                    assertEquals("part.parquet", batch.data().getVector("path")
                        .getObject(row).toString());
                    StructVector parsed = (StructVector) batch.data().getVector("stats_parsed");
                    if (mode.structuredStats()) {
                        assertNotNull(parsed);
                        assertEquals(1L, parsed.getChild("numRecords").getObject(row));
                        StructVector min = (StructVector) parsed.getChild("minValues");
                        assertEquals(1L, min.getChild("id").getObject(row));
                        if (mode.nestedStats(indexedColumns)) {
                            FieldVector value = min;
                            for (String name : leafPath) {
                                value = ((StructVector) value).getChild(name);
                                assertNotNull(value, name);
                            }
                            assertEquals(7L, value.getObject(row));
                        } else {
                            assertNull(min.getChild("nested"));
                        }
                    } else {
                        assertNull(parsed);
                    }
                    // Raw JSON stats pass through from the commit in every mode.
                    assertNotNull(batch.data().getVector("stats").getObject(row));
                    rows++;
                }
            }
        }
        assertEquals(1, rows);
    }

    private static List<String> leafPath(int depth) {
        List<String> path = new ArrayList<>(List.of("nested"));
        for (int level = 0; level < depth; level++) path.add("level_" + level);
        return path;
    }

    private static void assertLeafType(StructType schema, List<String> path) {
        DataType leaf = schema;
        for (String name : path) {
            leaf = ((StructType) leaf).fields().stream()
                .filter(field -> field.name().equals(name))
                .findFirst().orElseThrow().dataType();
        }
        assertEquals(DataType.Primitive.LONG, leaf);
    }

    private String createTable(int depth, int indexedColumns) throws Exception {
        String type = "\"long\"";
        String value = "7";
        String nulls = "0";
        for (int level = depth - 1; level >= 0; level--) {
            String name = "level_" + level;
            type = "{\"type\":\"struct\",\"fields\":[" + field(name, type) + "]}";
            value = "{\"" + name + "\":" + value + "}";
            nulls = "{\"" + name + "\":" + nulls + "}";
        }
        String schema = "{\"type\":\"struct\",\"fields\":[" + field("id", "\"long\"")
            + "," + field("nested", type) + "]}";
        String bounds = "{\"id\":1,\"nested\":" + value + "}";
        String stats = "{\"numRecords\":1,\"minValues\":" + bounds
            + ",\"maxValues\":" + bounds + ",\"nullCount\":{\"id\":0,\"nested\":" + nulls + "}}";
        return SnapshotTestUtils.createSingleCommitTable(directory, schema,
            Map.of("delta.dataSkippingNumIndexedCols", Integer.toString(indexedColumns)), stats);
    }

    private static String field(String name, String type) {
        return "{\"name\":\"" + name + "\",\"type\":" + type
            + ",\"nullable\":true,\"metadata\":{}}";
    }
}
