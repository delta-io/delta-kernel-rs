package delta.io.unified.benchmarks;

import static org.junit.jupiter.api.Assertions.*;

import delta.io.unified.expressions.Expression;
import delta.io.unified.expressions.Predicate;
import delta.io.unified.expressions.Scalar;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Checks DAT discovery, registry validation, and schema-aware predicate conversion. */
class WorkloadsTest {
    @TempDir Path root;

    private Path createTable(String directory, String name, String tags, String spec)
            throws Exception {
        Path table = root.resolve(directory);
        Files.createDirectories(table.resolve("delta"));
        Files.createDirectories(table.resolve("specs"));
        Files.writeString(
                table.resolve("tableInfo.json"),
                "{\"name\":\"" + name + "\",\"tags\":" + tags + "}");
        Files.writeString(table.resolve("specs/case.json"), spec);
        return table;
    }

    private Path registry(String json) throws Exception {
        Path path = root.resolve("registry.json");
        Files.writeString(path, json);
        return path;
    }

    /**
     * Keeps display names, on-disk registry keys, exact versions, and union tag selection aligned.
     */
    @Test
    void discoveryUsesLabelForNameDirectoryForRegistryAndAnyMatchingTag() throws Exception {
        createTable("disk-name", "label", "[\"a\",\"b\"]", "{\"type\":\"read\",\"version\":0}");
        createTable("other", "other", "[\"c\"]", "{\"type\":\"snapshot\"}");
        var cases =
                Workloads.load(
                        root,
                        registry("{\"disk-name\":{\"case\":[{\"name\":\"serial\"}]}}"),
                        "b,z");
        assertEquals(1, cases.size());
        assertEquals("label/case/serial", cases.get(0).name());
        assertEquals(0L, cases.get(0).version());
        assertTrue(cases.get(0).tableUrl().endsWith("disk-name/delta/"));
    }

    /**
     * Rejects invalid versions and snapshot, empty, duplicate, or unsupported registry settings.
     */
    @Test
    void invalidSpecsAndRegistryEntriesFailClearly() throws Exception {
        Path table = createTable("table", "label", "[]", "{\"type\":\"snapshot\",\"version\":-1}");
        Path registry = registry("{}");
        assertThrows(IllegalArgumentException.class, () -> Workloads.load(root, registry, ""));
        Files.writeString(table.resolve("specs/case.json"), "{\"type\":\"snapshot\"}");
        Files.writeString(registry, "{\"table\":{\"case\":[{\"name\":\"serial\"}]}}");
        assertThrows(IllegalArgumentException.class, () -> Workloads.load(root, registry, ""));
        Files.writeString(registry, "{\"table\":{\"case\":[]}}");
        assertThrows(IllegalArgumentException.class, () -> Workloads.load(root, registry, ""));
        Files.writeString(
                registry, "{\"table\":{\"case\":[{\"name\":\"serial\"},{\"name\":\"serial\"}]}}");
        assertThrows(IllegalArgumentException.class, () -> Workloads.load(root, registry, ""));
        Files.writeString(registry, "{\"table\":{\"case\":[{\"name\":\"serial\",\"extra\":1}]}}");
        assertThrows(IllegalArgumentException.class, () -> Workloads.load(root, registry, ""));
    }

    /**
     * Preserves integer column types and rejects unsupported SQL, missing columns, and overflow.
     */
    @Test
    void predicatesUseSnapshotColumnTypesAndRejectUnsupportedInput() {
        StructType schema =
                new StructType(
                        List.of(
                                new StructField("id", DataType.Primitive.LONG, true, Map.of()),
                                new StructField(
                                        "part", DataType.Primitive.INTEGER, true, Map.of())));
        Predicate.Binary less = (Predicate.Binary) Predicates.parse("id < 1000000", schema);
        assertEquals(Predicate.BinaryOp.LESS_THAN, less.op());
        assertEquals(new Expression.Literal(new Scalar.LongValue(1000000)), less.right());
        Predicate.Binary equal = (Predicate.Binary) Predicates.parse("part = 3", schema);
        assertEquals(new Expression.Literal(new Scalar.IntegerValue(3)), equal.right());
        assertThrows(IllegalArgumentException.class, () -> Predicates.parse("id > 3", schema));
        assertThrows(IllegalArgumentException.class, () -> Predicates.parse("missing = 3", schema));
        assertThrows(
                IllegalArgumentException.class,
                () -> Predicates.parse("part = 9999999999", schema));
    }
}
