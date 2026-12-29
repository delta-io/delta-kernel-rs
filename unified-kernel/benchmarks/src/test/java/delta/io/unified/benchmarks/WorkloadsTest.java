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
import org.openjdk.jmh.runner.options.Options;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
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

    @Test
    void launcherFiltersCasesAndRejectsUnsafeMeasurementOptions() throws Exception {
        // GIVEN: two local cases, with explicit workload roots disabling tag filtering.
        createTable("table", "label", "[]", "{\"type\":\"read\"}");
        createTable("other", "other", "[]", "{\"type\":\"snapshot\"}");
        Map<String, String> environment =
                Map.of(
                        "KERNEL_BENCH_WORKLOAD_DIR", root.toString(),
                        "KERNEL_BENCH_REGISTRY", registry("{}").toString(),
                        "BENCH_TAGS", "unmatched");
        PrintStream originalOut = System.out;
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(output));
            // WHEN: listing a selected case without starting a timed JMH run.
            assertNull(Main.options(new String[] {"--list", "--filter", "label/"}, environment));
            // THEN: only the requested case is listed, even with unmatched tags.
            assertEquals("label/case/serial" + System.lineSeparator(), output.toString());
            output.reset();
            Main.main(new String[] {"-h"});
            assertTrue(output.toString().contains("Usage:"));
        } finally {
            System.setOut(originalOut);
        }
        // WHEN: constructing a valid forked run with user-supplied JVM arguments.
        Options options =
                Main.options(
                        new String[] {
                            "--filter", "label/", "-f", "1", "-t", "1", "-jvmArgsAppend", "-Xmx128m"
                        },
                        environment);
        // THEN: selection and mandatory native flags survive without starting JMH measurement.
        assertEquals(
                List.of("label/case/serial"), List.copyOf(options.getParameter("caseName").get()));
        assertTrue(options.getJvmArgsAppend().get().contains("-Xmx128m"));
        assertTrue(
                options.getJvmArgsAppend()
                        .get()
                        .contains("--add-opens=java.base/java.nio=ALL-UNNAMED"));
        assertTrue(options.getJvmArgsAppend().get().contains("--enable-native-access=ALL-UNNAMED"));
        assertTrue(options.shouldFailOnError().get());
        assertThrows(IllegalArgumentException.class, () -> Main.main(new String[] {"--filter"}));
        // WHEN / THEN: invalid selections and unsafe fork/thread options fail before measurement.
        for (String[] args :
                List.of(
                        new String[] {"--filter"},
                        new String[] {"--filter", "missing"},
                        new String[] {"-f", "0"},
                        new String[] {"-t", "2"})) {
            assertThrows(IllegalArgumentException.class, () -> Main.options(args, environment));
        }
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
        // GIVEN: a table whose spec and registry can be independently invalid.
        Path table = createTable("table", "label", "[]", "{\"type\":\"snapshot\",\"version\":-1}");
        // WHEN / THEN: reject each invalid version or registry configuration.
        Path registry = registry("{}");
        for (String[] invalid :
                List.of(
                        new String[] {"null", "Registry must be an object"},
                        new String[] {"{\"table\":null}", "Invalid table registry"},
                        new String[] {"{\"table\":{\"case\":null}}", "Empty or invalid configs"},
                        new String[] {
                            "{\"table\":{\"case\":[null]}}", "Unsupported registry config"
                        },
                        new String[] {
                            "{\"table\":{\"case\":[{}]}}", "Unsupported registry config"
                        })) {
            Files.writeString(registry, invalid[0]);
            assertTrue(
                    assertThrows(
                                    IllegalArgumentException.class,
                                    () -> Workloads.load(root, registry, ""))
                            .getMessage()
                            .contains(invalid[1]));
        }
        Files.writeString(registry, "{}");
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

    @Test
    void unsupportedInputsFailWithSpecificReasons() throws Exception {
        // GIVEN: an otherwise valid snapshot workload.
        Path table = createTable("table", "label", "[]", "{\"type\":\"snapshot\"}");
        Path registry = registry("{}");
        String[][] specs = {
            {"{\"type\":\"snapshot\",\"timestamp\":\"now\"}", "Timestamp unsupported"},
            {"{\"type\":\"read\",\"columns\":[]}", "Columns unsupported"},
            {"{\"type\":\"snapshot\",\"extra\":1}", "Unsupported field"},
            {"{\"type\":\"other\"}", "Unsupported workload"},
            {"{\"type\":\"snapshot\",\"predicate\":\"x = 1\"}", "Snapshot predicate"}
        };
        // WHEN / THEN: each unsupported spec fails for its own reason.
        for (String[] entry : specs) {
            Files.writeString(table.resolve("specs/case.json"), entry[0]);
            assertTrue(
                    assertThrows(
                                    IllegalArgumentException.class,
                                    () -> Workloads.load(root, registry, ""))
                            .getMessage()
                            .contains(entry[1]));
        }
        Files.writeString(table.resolve("specs/case.json"), "{\"type\":\"read\"}");
        Files.writeString(registry, "{\"table\":{\"case\":[{\"name\":\"parallel\"}]}}");
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> Workloads.load(root, registry, ""))
                        .getMessage()
                        .contains("Unsupported config: parallel"));
        Files.writeString(registry, "{}");
        for (String[] entry :
                new String[][] {
                    {"{\"name\":\"label\",\"catalogInfo\":{}}", "Catalog workloads"},
                    {"{\"name\":\"label\",\"tablePath\":\"s3://bucket/table\"}", "Only local file"}
                }) {
            Files.writeString(table.resolve("tableInfo.json"), entry[0]);
            assertTrue(
                    assertThrows(
                                    IllegalArgumentException.class,
                                    () -> Workloads.load(root, registry, ""))
                            .getMessage()
                            .contains(entry[1]));
        }
        Files.writeString(table.resolve("tableInfo.json"), "{\"name\":\"label\"}");
        Files.delete(table.resolve("delta"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> Workloads.load(root, registry, ""))
                        .getMessage()
                        .contains("Missing table"));
        Files.createDirectory(table.resolve("delta"));
        Files.delete(table.resolve("specs/case.json"));
        Files.writeString(table.resolve("specs/ignored.txt"), "ignored");
        Files.createDirectory(table.resolve("specs/ignored-directory"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> Workloads.load(root, registry, ""))
                        .getMessage()
                        .contains("No specifications"));
        Files.writeString(table.resolve("specs/case.json"), "{\"type\":\"read\"}");
        createTable("duplicate", "label", "[]", "{\"type\":\"read\"}");
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> Workloads.load(root, registry, ""))
                        .getMessage()
                        .contains("Duplicate case"));
    }

    /** Checks typed DAT specs and rejects scalar coercions that would change workload meaning. */
    @Test
    void typedSpecificationsPreserveDatValuesAndRejectInvalidTypes() throws Exception {
        // GIVEN: one table with unused DAT metadata and a serial registry entry.
        Path table = createTable("table", "label", "[\"base\"]", "{\"type\":\"read\"}");
        Path registry = registry("{\"table\":{\"case\":[{\"name\":\"serial\"}]}}");
        Files.writeString(
                table.resolve("tableInfo.json"),
                "{\"name\":\"label\",\"tags\":[\"base\"],\"schema\":{\"fields\":[]}}");

        // WHEN / THEN: read versions and predicates bind without changing the workload name.
        Files.writeString(
                table.resolve("specs/case.json"),
                "{\"type\":\"read\",\"version\":42,\"predicate\":\"id <"
                        + " 500\",\"expected\":{},\"error\":null}");
        var read = Workloads.load(root, registry, "base").get(0);
        assertEquals("label/case/serial", read.name());
        assertEquals(42L, read.version());
        assertEquals("id < 500", read.predicate());

        Files.writeString(registry, "{}");
        for (String type : List.of("snapshot", "snapshotConstruction", "snapshot_construction")) {
            Files.writeString(table.resolve("specs/case.json"), "{\"type\":\"" + type + "\"}");
            assertEquals("label/case", Workloads.load(root, registry, "base").get(0).name());
        }
        for (String spec :
                List.of(
                        "null",
                        "{\"type\":\"read\",\"version\":-1}",
                        "{\"type\":\"read\",\"version\":1.5}",
                        "{\"type\":\"read\",\"version\":\"1\"}",
                        "{\"type\":\"read\",\"version\":\"\"}",
                        "{\"type\":\"read\",\"version\":true}",
                        "{\"type\":\"read\",\"version\":9223372036854775808}",
                        "{\"type\":\"read\",\"predicate\":1}")) {
            Files.writeString(table.resolve("specs/case.json"), spec);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> Workloads.load(root, registry, "base"),
                    spec);
        }
        Files.writeString(table.resolve("specs/case.json"), "{\"type\":\"read\"}");
        for (String metadata :
                List.of(
                        "null",
                        "{}",
                        "{\"name\":123}",
                        "{\"name\":\"label\",\"tags\":[123]}",
                        "{\"name\":\"label\",\"tags\":null}")) {
            Files.writeString(table.resolve("tableInfo.json"), metadata);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> Workloads.load(root, registry, "base"),
                    metadata);
        }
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
                                new StructField("part", DataType.Primitive.INTEGER, true, Map.of()),
                                new StructField("short", DataType.Primitive.SHORT, true, Map.of()),
                                new StructField("byte", DataType.Primitive.BYTE, true, Map.of()),
                                new StructField(
                                        "text", DataType.Primitive.STRING, true, Map.of())));
        Predicate.Binary less = (Predicate.Binary) Predicates.parse("id < 1000000", schema);
        assertEquals(Predicate.BinaryOp.LESS_THAN, less.op());
        assertEquals(new Expression.Literal(new Scalar.LongValue(1000000)), less.right());
        Predicate.Binary equal = (Predicate.Binary) Predicates.parse("part = 3", schema);
        assertEquals(new Expression.Literal(new Scalar.IntegerValue(3)), equal.right());
        assertEquals(
                new Expression.Literal(new Scalar.ShortValue((short) -32768)),
                ((Predicate.Binary) Predicates.parse("short = -32768", schema)).right());
        assertEquals(
                new Expression.Literal(new Scalar.ByteValue((byte) 127)),
                ((Predicate.Binary) Predicates.parse("byte = 127", schema)).right());
        for (String sql :
                List.of(
                        "id = 9223372036854775808",
                        "short = 32768",
                        "short = -32769",
                        "byte = 128",
                        "byte = -129",
                        "part = -2147483649",
                        "text = 1")) {
            assertThrows(IllegalArgumentException.class, () -> Predicates.parse(sql, schema), sql);
        }
        assertThrows(IllegalArgumentException.class, () -> Predicates.parse("id > 3", schema));
        assertThrows(IllegalArgumentException.class, () -> Predicates.parse("missing = 3", schema));
        assertThrows(
                IllegalArgumentException.class,
                () -> Predicates.parse("part = 9999999999", schema));
    }
}
