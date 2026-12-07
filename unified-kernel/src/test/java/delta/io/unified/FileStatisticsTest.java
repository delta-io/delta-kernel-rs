package delta.io.unified;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import delta.io.unified.engine.Engine;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileStatisticsTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(doubles = {Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY})
    void typedStatisticsPreserveNonFiniteAndExactNumbers(double special) throws Exception {
        StructType schema = new StructType(List.of(
            new StructField("wide", DataType.Primitive.LONG, true, Map.of()),
            new StructField("decimal", new DataType.Decimal(38, 9), true, Map.of()),
            new StructField("single", DataType.Primitive.FLOAT, true, Map.of()),
            new StructField("double", DataType.Primitive.DOUBLE, true, Map.of())));
        List<Field> bounds = List.of(
            field("wide", new ArrowType.Int(64, true)),
            field("decimal", new ArrowType.Decimal(38, 9, 128)),
            field("single", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
            field("double", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)));
        List<Field> statistics = List.of(
            field("numRecords", new ArrowType.Int(64, true)),
            new Field("minValues", FieldType.nullable(ArrowType.Struct.INSTANCE), bounds),
            new Field("maxValues", FieldType.nullable(ArrowType.Struct.INSTANCE), bounds));
        BigDecimal exact = new BigDecimal("12345678901234567890123456789.123456789");

        // GIVEN: typed Arrow statistics with values that a JSON-to-double conversion would lose.
        try (Engine engine = Engine.defaultEngine(Map.of());
                BufferAllocator allocator = new RootAllocator()) {
            createTable(engine, directory, schema);
            try (Snapshot snapshot = Snapshot.load(engine, directory.toUri().toString());
                    UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "statistics-test", "WRITE", true);
                    Transaction transaction = builder.build();
                    VectorSchemaRoot batch = addFileBatch(allocator, statistics)) {
                StructVector stats = (StructVector) batch.getVector("stats");
                ((BigIntVector) stats.getChild("numRecords")).setSafe(0, 9007199254740993L);
                for (String name : List.of("minValues", "maxValues")) {
                    StructVector values = (StructVector) stats.getChild(name);
                    values.setIndexDefined(0);
                    ((BigIntVector) values.getChild("wide")).setSafe(0,
                        name.equals("minValues") ? Long.MIN_VALUE : Long.MAX_VALUE);
                    ((DecimalVector) values.getChild("decimal")).setSafe(0, exact);
                    ((Float4Vector) values.getChild("single")).setSafe(0, (float) special);
                    ((Float8Vector) values.getChild("double")).setSafe(0, special);
                }
                batch.setRowCount(1);

                // WHEN: Java transfers the typed batch to Rust, which serializes the commit.
                try (EngineData data = EngineData.fromArrow(engine, allocator, batch)) {
                    transaction.addFiles(data);
                    assertEquals(1, transaction.commit());
                }
            }

            // THEN: the persisted statistics retain exact integers, decimals, and float tokens.
            JsonNode stats = committedStats(directory, 1);
            assertEquals(9007199254740993L, stats.path("numRecords").longValue());
            for (String name : List.of("minValues", "maxValues")) {
                JsonNode values = stats.path(name);
                assertTrue(values.path("wide").isIntegralNumber());
                assertEquals(name.equals("minValues") ? Long.MIN_VALUE : Long.MAX_VALUE,
                    values.path("wide").longValue());
                assertEquals(0, exact.compareTo(values.path("decimal").decimalValue()));
                assertEquals(Double.toString(special), values.path("single").textValue());
                assertEquals(Double.toString(special), values.path("double").textValue());
            }
        }
    }

    static void createTable(Engine engine, Path directory, StructType schema) {
        try (CreateTableTransactionBuilder builder = CreateTableTransactionBuilder.create(
                engine, directory.toUri().toString(), schema, "statistics-test", true);
                CreateTableTransaction transaction = builder.build()) {
            assertEquals(0, transaction.commit());
        }
    }

    static Field field(String name, ArrowType type) {
        return new Field(name, FieldType.nullable(type), null);
    }

    static VectorSchemaRoot addFileBatch(BufferAllocator allocator, List<Field> statistics) {
        Field partitionValues = new Field("partitionValues",
            FieldType.nullable(new ArrowType.Map(false)), List.of(
                new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(
                    new Field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null),
                    field("value", ArrowType.Utf8.INSTANCE)))));
        VectorSchemaRoot batch = VectorSchemaRoot.create(new Schema(List.of(
            new Field("path", FieldType.notNullable(ArrowType.LargeUtf8.INSTANCE), null),
            partitionValues,
            field("size", new ArrowType.Int(64, true)),
            field("modificationTime", new ArrowType.Int(64, true)),
            new Field("stats", FieldType.nullable(ArrowType.Struct.INSTANCE), statistics))), allocator);
        batch.allocateNew();
        ((LargeVarCharVector) batch.getVector("path")).setSafe(0,
            "statistics.parquet".getBytes(StandardCharsets.UTF_8));
        ((BigIntVector) batch.getVector("size")).setSafe(0, 1);
        ((BigIntVector) batch.getVector("modificationTime")).setSafe(0, 1);
        MapVector partitions = (MapVector) batch.getVector("partitionValues");
        partitions.startNewValue(0);
        partitions.endValue(0, 0);
        ((StructVector) batch.getVector("stats")).setIndexDefined(0);
        return batch;
    }

    static JsonNode committedStats(Path directory, long version) throws Exception {
        ObjectMapper mapper = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        for (String line : Files.readAllLines(directory.resolve("_delta_log")
                .resolve(String.format("%020d.json", version)))) {
            JsonNode add = mapper.readTree(line).get("add");
            if (add != null) {
                return mapper.readTree(add.path("stats").textValue());
            }
        }
        throw new AssertionError("No Add action in commit " + version);
    }
}
