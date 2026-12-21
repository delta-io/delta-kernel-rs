package delta.io.unified;

import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.DeltaException;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.expressions.Expression.Column;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CreateTableLayoutTest {
    private static final StructType SCHEMA = new StructType(List.of(
        new StructField("id", DataType.Primitive.LONG, true, Map.of()),
        new StructField("category", DataType.Primitive.STRING, true, Map.of()),
        new StructField("literal.name", DataType.Primitive.STRING, true, Map.of())));

    @TempDir Path tempDir;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void layoutRoundTripsInColumnOrder(boolean clustering) throws IOException {
        String url = tableUrl();
        List<String> columns = List.of("category", "literal.name");
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            setColumns(builder, columns, clustering).withTableProperty("custom.tag", "layout");
            try (CreateTableTransaction transaction = builder.build()) {
                assertEquals(0, transaction.commit());
            }
            try (Snapshot snapshot = Snapshot.load(engine, url)) {
                assertEquals(SCHEMA, snapshot.schema());
                assertEquals("layout", snapshot.metadata().configuration().get("custom.tag"));
                assertLayout(snapshot, columns, clustering);
            }
            assertThrows(APIException.class, () -> setColumns(builder, columns, clustering));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lastLayoutReplacesThePreviousLayout(boolean clustering) throws IOException {
        String url = tableUrl();
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            setColumns(builder, List.of("id"), !clustering);
            setColumns(builder, List.of("category"), clustering);
            try (CreateTableTransaction transaction = builder.build()) {
                transaction.commit();
            }
            try (Snapshot snapshot = Snapshot.load(engine, url)) {
                assertLayout(snapshot, List.of("category"), clustering);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void kernelValidatesEmptyLayoutAtBuild(boolean clustering) throws IOException {
        String url = tableUrl();
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            builder.withClusteringColumns(List.of(new Column(List.of("id"))));
            setColumns(builder, List.of(), clustering);
            if (clustering) {
                try (CreateTableTransaction transaction = builder.build()) {
                    transaction.commit();
                }
                try (Snapshot snapshot = Snapshot.load(engine, url)) {
                    assertLayout(snapshot, List.of(), true);
                }
            } else {
                RustKernelException error = assertThrows(RustKernelException.class, builder::build);
                assertTrue(error.getMessage().contains("requires at least one column"));
            }
            assertThrows(APIException.class, builder::build);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void kernelRejectsMissingColumnsAtBuildAndConsumesBuilder(boolean clustering)
            throws IOException {
        String url = tableUrl();
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            setColumns(builder, List.of("missing"), clustering);
            assertMissingColumn(builder, clustering);
            assertThrows(APIException.class, () -> builder.withPartitionColumns(List.of("id")));
            assertThrows(APIException.class, builder::build);
        }
    }

    @Test
    void javaValidationFailureRetainsBuilder() throws IOException {
        String url = tableUrl();
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            assertThrows(NullPointerException.class, () -> builder.withPartitionColumns(null));
            assertThrows(NullPointerException.class,
                () -> builder.withClusteringColumns(
                    Arrays.asList(new Column(List.of("id")), null)));
            builder.withPartitionColumns(List.of("category"));
            try (CreateTableTransaction transaction = builder.build()) {
                transaction.commit();
            }
            try (Snapshot snapshot = Snapshot.load(engine, url)) {
                assertLayout(snapshot, List.of("category"), false);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nestedClusteringRoundTripsWithLiteralDots(boolean columnMapping) throws IOException {
        String url = tableUrl();
        StructType schema = new StructType(List.of(
            new StructField("parent", new StructType(List.of(
                new StructField("child", DataType.Primitive.STRING, true, Map.of()))),
                true, Map.of()),
            new StructField("literal.name", DataType.Primitive.INTEGER, true, Map.of())));
        List<Column> columns = List.of(
            new Column(List.of("parent", "child")), new Column(List.of("literal.name")));
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = CreateTableTransactionBuilder.create(
                    engine, url, schema, "layout-test", false)) {
            builder.withPartitionColumns(List.of("literal.name"));
            builder.withClusteringColumns(columns);
            if (columnMapping) {
                builder.withTableProperty("delta.columnMapping.mode", "name");
            }
            try (CreateTableTransaction transaction = builder.build()) {
                assertEquals(0, transaction.commit());
            }
            try (Snapshot snapshot = Snapshot.load(engine, url)) {
                var actual = snapshot.clusteringColumns().orElseThrow();
                assertEquals(columns.stream().map(Column::path).toList(), actual.stream()
                    .map(Snapshot.ClusteringColumn::logicalName).toList());
                assertTrue(snapshot.metadata().partitionColumns().isEmpty());
                for (var column : actual) {
                    assertEquals(column.logicalName().size(), column.physicalName().size());
                    assertEquals(columnMapping,
                        !column.logicalName().equals(column.physicalName()));
                }
            }
        }
    }

    @Test
    void emptyClusteringPathIsValidatedByKernelAtBuild() throws IOException {
        String url = tableUrl();
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            builder.withClusteringColumns(List.of(new Column(List.of())));
            assertThrows(RustKernelException.class, builder::build);
            assertThrows(APIException.class, builder::build);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void emptyColumnNameIsValidatedByKernelAtBuild(boolean clustering) throws IOException {
        String url = tableUrl();
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            setColumns(builder, List.of(""), clustering);
            assertMissingColumn(builder, clustering);
            assertThrows(APIException.class, builder::build);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void layoutWithColumnMapping(boolean clustering) throws IOException {
        String url = tableUrl();
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = builder(engine, url)) {
            setColumns(builder, List.of("category"), clustering)
                .withTableProperty("delta.columnMapping.mode", "name");
            try (CreateTableTransaction transaction = builder.build()) {
                assertEquals(0, transaction.commit());
            }
            try (Snapshot snapshot = Snapshot.load(engine, url)) {
                assertLayout(snapshot, List.of("category"), clustering);
                if (clustering) {
                    var column = snapshot.clusteringColumns().orElseThrow().get(0);
                    Object physicalName = snapshot.schema().fields().stream()
                        .filter(field -> field.name().equals("category"))
                        .findFirst().orElseThrow().metadata()
                        .get("delta.columnMapping.physicalName");
                    assertNotEquals(column.logicalName(), column.physicalName());
                    assertEquals(List.of(physicalName), column.physicalName());
                }
            }
        }
    }

    private String tableUrl() throws IOException {
        return Files.createDirectory(tempDir.resolve("table")).toUri().toString();
    }

    private static CreateTableTransactionBuilder builder(Engine engine, String url) {
        return CreateTableTransactionBuilder.create(engine, url, SCHEMA, "layout-test", false);
    }

    private static CreateTableTransactionBuilder setColumns(
            CreateTableTransactionBuilder builder, List<String> columns, boolean clustering) {
        return clustering
            ? builder.withClusteringColumns(columns.stream()
                .map(name -> new Column(List.of(name))).toList())
            : builder.withPartitionColumns(columns);
    }

    private static void assertMissingColumn(CreateTableTransactionBuilder builder, boolean clustering) {
        if (clustering) {
            assertThrows(RustKernelException.class, builder::build);
        } else {
            DeltaException error = assertThrows(DeltaException.class, builder::build);
            assertEquals("DELTA_PARTITION_COLUMN_NOT_FOUND", error.condition());
        }
    }

    private static void assertLayout(Snapshot snapshot, List<String> columns, boolean clustering) {
        if (clustering) {
            assertTrue(snapshot.metadata().partitionColumns().isEmpty());
            assertEquals(columns.stream().map(List::of).toList(), snapshot.clusteringColumns()
                .orElseThrow().stream().map(Snapshot.ClusteringColumn::logicalName).toList());
            assertTrue(snapshot.protocol().writerFeatures().contains("clustering"));
            assertTrue(snapshot.protocol().writerFeatures().contains("domainMetadata"));
        } else {
            assertEquals(columns, snapshot.metadata().partitionColumns());
            assertTrue(snapshot.clusteringColumns().isEmpty());
        }
    }
}
