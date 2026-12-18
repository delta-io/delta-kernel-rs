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
import delta.io.unified.metrics.LastCheckpointReadOutcome;
import delta.io.unified.metrics.MetricEvent;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.openjdk.jmh.infra.Blackhole;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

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
        // GIVEN: a selected read and an excluded unsupported table.
        Path excluded = root.resolve("excluded");
        Files.createDirectories(excluded);
        Files.writeString(
                excluded.resolve("tableInfo.json"),
                "{\"name\":\"excluded\",\"tags\":[\"other\"],\"catalogInfo\":{}}");
        Path table = root.resolve("table");
        Files.createDirectories(table.resolve("specs"));
        String url =
                Path.of("../../kernel/tests/data/basic_partitioned")
                        .toAbsolutePath()
                        .toUri()
                        .toString();
        Files.writeString(
                table.resolve("tableInfo.json"),
                "{\"name\":\"fixture\",\"tags\":[\"selected\"],\"tablePath\":\"" + url + "\"}");
        Path spec = table.resolve("specs/read.json");
        Files.writeString(spec, "{\"type\":\"read\",\"version\":0,\"predicate\":\"missing < 2\"}");
        Path registry = root.resolve("registry.json");
        Files.writeString(registry, "{}");
        String previousRoot = System.getProperty("kernel.bench.workloads");
        String previousRegistry = System.getProperty("kernel.bench.registry");
        String previousTags = System.getProperty("kernel.bench.tags");
        PrintStream originalOut = System.out;
        try {
            System.setProperty("kernel.bench.workloads", root.toString());
            System.setProperty("kernel.bench.registry", registry.toString());
            System.setProperty("kernel.bench.tags", "selected");
            assertEquals(1, Workloads.load(root, registry, "selected").size());
            // WHEN: predicate setup fails after the snapshot is created.
            KernelBenchmark failed = new KernelBenchmark();
            failed.caseName = "fixture/read/serial";
            assertThrows(IllegalArgumentException.class, failed::setup);
            // THEN: both resources are closed, and a subsequent valid trial succeeds.
            assertTrue(failed.snapshot.isClosed());
            assertTrue(failed.engine.isClosed());
            Files.writeString(
                    spec, "{\"type\":\"read\",\"version\":0,\"predicate\":\"number < 2\"}");
            KernelBenchmark benchmark = new KernelBenchmark();
            benchmark.caseName = failed.caseName;
            benchmark.setup();
            benchmark.execute(null);
            benchmark.execute(null);
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            System.setOut(new PrintStream(output));
            // WHEN: teardown profiles one operation and releases the trial.
            benchmark.tearDown();
            // THEN: profiling excludes timed invocations and closes resources.
            assertTrue(benchmark.snapshot.isClosed());
            assertTrue(benchmark.engine.isClosed());
            assertTrue(output.toString().contains("scan.selected=1"), output.toString());
            // WHEN: profiling snapshots and predicate-free reads at latest and exact versions.
            Blackhole blackhole =
                    new Blackhole(
                            "Today's password is swordfish. I understand instantiating Blackholes"
                                    + " directly is dangerous.");
            for (boolean read : List.of(false, true)) {
                for (String version : List.of("", ",\"version\":0")) {
                    Files.writeString(
                            spec,
                            "{\"type\":\"" + (read ? "read" : "snapshot") + "\"" + version + "}");
                    KernelBenchmark trial = new KernelBenchmark();
                    trial.caseName = "fixture/read" + (read ? "/serial" : "");
                    trial.setup();
                    trial.execute(blackhole);
                    output.reset();
                    trial.tearDown();
                    // THEN: each operation has its own IO profile and deterministic cleanup.
                    assertTrue(output.toString().contains("IO profile " + trial.caseName));
                    assertTrue(trial.engine.isClosed());
                    if (read) assertTrue(trial.snapshot.isClosed());
                    else assertNull(trial.snapshot);
                }
            }
            KernelBenchmark unknown = new KernelBenchmark();
            unknown.caseName = "unknown";
            assertThrows(IllegalArgumentException.class, unknown::setup);
            assertNull(unknown.engine);
            // WHEN: snapshot loading fails before a snapshot is assigned.
            Files.writeString(
                    table.resolve("tableInfo.json"),
                    "{\"name\":\"fixture\",\"tags\":[\"selected\"],\"tablePath\":\""
                            + root.resolve("missing").toUri()
                            + "\"}");
            Files.writeString(spec, "{\"type\":\"read\"}");
            KernelBenchmark missing = new KernelBenchmark();
            missing.caseName = "fixture/read/serial";
            assertThrows(RuntimeException.class, missing::setup);
            // THEN: failure closes the engine without requiring a snapshot handle.
            assertNull(missing.snapshot);
            assertTrue(missing.engine.isClosed());

        } finally {
            System.setOut(originalOut);
            if (previousTags == null) System.clearProperty("kernel.bench.tags");
            else System.setProperty("kernel.bench.tags", previousTags);
            if (previousRoot == null) System.clearProperty("kernel.bench.workloads");
            else System.setProperty("kernel.bench.workloads", previousRoot);
            if (previousRegistry == null) System.clearProperty("kernel.bench.registry");
            else System.setProperty("kernel.bench.registry", previousRegistry);
        }
    }

    @Test
    void ioProfilesAggregateEventsAndResetWithoutChangingPriorSnapshots() {
        // GIVEN: independent events from multiple operations and an unrelated storage copy.
        Metrics metrics = new Metrics();
        UUID operation = UUID.randomUUID();
        var correlation = Optional.<String>empty();
        for (MetricEvent event :
                List.of(
                        new MetricEvent.StorageListCompleted(0, 3),
                        new MetricEvent.StorageReadCompleted(0, 2, 10),
                        new MetricEvent.StorageReadCompleted(0, 1, 20),
                        new MetricEvent.JsonReadCompleted(2, 100),
                        new MetricEvent.ParquetReadCompleted(1, 64),
                        new MetricEvent.CrcReadSuccess(50, 0, operation, correlation),
                        new MetricEvent.CrcReadFailure(operation, correlation),
                        new MetricEvent.LastCheckpointReadCompleted(
                                LastCheckpointReadOutcome.SUCCESS, 0, operation, correlation),
                        new MetricEvent.LogSegmentLoadSuccess(
                                MetricEvent.TableType.PATH_BASED,
                                MetricEvent.LogSegmentLoadType.FULL,
                                0,
                                2,
                                1,
                                0,
                                true,
                                0,
                                operation,
                                correlation),
                        new MetricEvent.LogSegmentLoadSuccess(
                                MetricEvent.TableType.PATH_BASED,
                                MetricEvent.LogSegmentLoadType.FULL,
                                0,
                                3,
                                2,
                                1,
                                false,
                                0,
                                operation,
                                correlation),
                        new MetricEvent.ScanMetadataCompleted(
                                MetricEvent.TableType.PATH_BASED,
                                0,
                                3,
                                3,
                                2,
                                10,
                                0,
                                0,
                                1,
                                3,
                                0,
                                0,
                                0,
                                operation,
                                correlation),
                        new MetricEvent.StorageCopyCompleted(0))) {
            metrics.record(event);
        }
        // WHEN: taking a profile snapshot and resetting for the next operation.
        Map<String, Long> profile = metrics.snapshot();
        metrics.reset();
        // THEN: counters retain byte/file units, aggregate calls, and omit unrelated events.
        assertTrue(metrics.snapshot().isEmpty());
        assertEquals(2L, profile.get("storage.read.calls"));
        assertEquals(3L, profile.get("storage.read.files"));
        assertEquals(30L, profile.get("storage.read.bytes"));
        assertEquals(64L, profile.get("parquet.bytes"));
        assertEquals(1L, profile.get("crc.success"));
        assertEquals(1L, profile.get("crc.failure"));
        assertEquals(50L, profile.get("crc.bytes"));
        assertEquals(2L, profile.get("logSegment.loads"));
        assertEquals(5L, profile.get("logSegment.commits"));
        assertEquals(3L, profile.get("logSegment.checkpoints"));
        assertEquals(1L, profile.get("logSegment.compactions"));
        assertEquals(1L, profile.get("logSegment.crcFiles"));
        assertEquals(2L, profile.get("scan.selected"));
        assertEquals(1L, profile.get("scan.filtered"));
        assertFalse(profile.containsKey("storage.copy.calls"));
        assertThrows(UnsupportedOperationException.class, () -> profile.put("extra", 1L));
    }
}
