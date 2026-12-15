package delta.io.unified.benchmarks;

import static org.junit.jupiter.api.Assertions.*;

import delta.io.unified.CloseableIterator;
import delta.io.unified.Scan;
import delta.io.unified.ScanBuilder;
import delta.io.unified.ScanMetadataBatch;
import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotBuilder;
import delta.io.unified.StatsOptions;
import delta.io.unified.engine.Engine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/** Exercises benchmark setup, scanning, profiling, and cleanup against a real local Delta table. */
class BenchmarkIntegrationTest {
    /** Scans version zero with a predicate and verifies selected metadata and closed resources. */
    @Test
    void exactVersionAndPredicateSelectExpectedMetadataRows() {
        String url =
                Path.of("../../kernel/tests/data/basic_partitioned")
                        .toAbsolutePath()
                        .toUri()
                        .toString();
        Engine engine = Engine.defaultEngine(Map.of());
        Snapshot snapshot;
        try (SnapshotBuilder builder = SnapshotBuilder.forTable(engine, url)) {
            snapshot = builder.atVersion(0).build();
        }
        try (engine;
                snapshot;
                ScanBuilder builder = snapshot.scanBuilder()) {
            assertEquals(0, snapshot.version());
            builder.withStats(StatsOptions.allStruct())
                    .withPredicate(Predicates.parse("number < 2", snapshot.schema()));
            Scan scan = builder.build();
            try (scan;
                    CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
                int selected = 0;
                while (batches.hasNext()) {
                    ScanMetadataBatch batch = batches.next();
                    boolean[] mask = batch.selection().orElse(null);
                    if (mask == null) selected += batch.data().getRowCount();
                    else for (boolean keep : mask) if (keep) selected++;
                }
                assertEquals(1, selected);
            }
            assertTrue(scan.isClosed());
        }
        assertTrue(snapshot.isClosed());
        assertTrue(engine.isClosed());
    }

    /**
     * Recovers from invalid setup and excludes timed operations from the single-operation profile.
     */
    @Test
    void trialProfilesExactlyOneOperationAndRecoversFromSetupFailure(@TempDir Path root)
            throws Exception {
        Path table = root.resolve("table");
        Files.createDirectories(table.resolve("specs"));
        String url =
                Path.of("../../kernel/tests/data/basic_partitioned")
                        .toAbsolutePath()
                        .toUri()
                        .toString();
        Files.writeString(
                table.resolve("tableInfo.json"),
                "{\"name\":\"fixture\",\"tablePath\":\"" + url + "\"}");
        Path spec = table.resolve("specs/read.json");
        Files.writeString(spec, "{\"type\":\"read\",\"version\":0,\"predicate\":\"missing < 2\"}");
        Path registry = root.resolve("registry.json");
        Files.writeString(registry, "{}");
        String previousRoot = System.getProperty("kernel.bench.workloads");
        String previousRegistry = System.getProperty("kernel.bench.registry");
        PrintStream originalOut = System.out;
        try {
            System.setProperty("kernel.bench.workloads", root.toString());
            System.setProperty("kernel.bench.registry", registry.toString());
            KernelBenchmark failed = new KernelBenchmark();
            failed.caseName = "fixture/read/serial";
            assertThrows(IllegalArgumentException.class, failed::setup);
            Files.writeString(
                    spec, "{\"type\":\"read\",\"version\":0,\"predicate\":\"number < 2\"}");
            KernelBenchmark benchmark = new KernelBenchmark();
            benchmark.caseName = failed.caseName;
            benchmark.setup();
            benchmark.execute(null);
            benchmark.execute(null);
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            System.setOut(new PrintStream(output));
            benchmark.tearDown();
            assertTrue(output.toString().contains("scan.selected=1"), output.toString());
        } finally {
            System.setOut(originalOut);
            if (previousRoot == null) System.clearProperty("kernel.bench.workloads");
            else System.setProperty("kernel.bench.workloads", previousRoot);
            if (previousRegistry == null) System.clearProperty("kernel.bench.registry");
            else System.setProperty("kernel.bench.registry", previousRegistry);
        }
    }
}
