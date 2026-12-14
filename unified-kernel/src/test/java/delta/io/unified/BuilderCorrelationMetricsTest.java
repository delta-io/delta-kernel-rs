package delta.io.unified;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.metrics.KernelMetrics;
import delta.io.unified.metrics.MetricEvent;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Exercises correlation through real consuming native builders and retained metric callbacks. */
class BuilderCorrelationMetricsTest {
    private static final List<MetricEvent> EVENTS = new CopyOnWriteArrayList<>();
    @TempDir Path tempDir;
    private String table;

    @BeforeAll
    static void bindMetrics() {
        KernelMetrics.bind(EVENTS::add);
    }

    @BeforeEach
    void prepareTable() throws Exception {
        EVENTS.clear();
        table = SnapshotTestUtils.createTwoVersionTable(tempDir);
    }

    @Test
    void snapshotIdsAreCopiedReplacedClearedAndAppliedToEveryBuildMode() {
        String id = "request-\u4e2d\u6587";
        try (Engine engine = Engine.defaultEngine(Map.of());
             SnapshotBuilder fresh = SnapshotBuilder.forTable(engine, table)) {
            fresh.withCorrelationId("replaced").withCorrelationId(id).atVersion(0);
            assertThrows(NullPointerException.class, () -> fresh.withCorrelationId(null));
            try (Snapshot base = fresh.build();
                 SnapshotBuilder incremental = SnapshotBuilder.fromSnapshot(engine, base);
                 Snapshot updated = incremental.withCorrelationId("incremental").build();
                 SnapshotBuilder hinted = SnapshotBuilder.forTable(engine, table);
                 Snapshot fromHint = hinted.withSnapshotHint(updated.toSnapshotHint())
                     .withCorrelationId("hint").build();
                 SnapshotBuilder cleared = SnapshotBuilder.forTable(engine, table);
                 Snapshot withoutId = cleared.withCorrelationId("cleared")
                     .withCorrelationId("").build()) {
                assertEquals(0, base.version());
                assertEquals(1, updated.version());
                assertEquals(1, fromHint.version());
                assertEquals(1, withoutId.version());
            }
        }
        List<MetricEvent.SnapshotBuildSuccess> reports = snapshotReports();
        assertEquals(List.of(Optional.of(id), Optional.of("incremental"), Optional.of("hint"),
            Optional.empty()), reports.stream().map(r -> r.correlationId()).toList());
        assertEquals(4, reports.stream().map(r -> r.operationId()).distinct().count());
        // Callback slices and builder input allocations have both been released by this point.
        assertEquals(id, reports.get(0).correlationId().orElseThrow());
    }

    @Test
    void emptyCorrelationIdsAreAcceptedOnFreshBuildersAndReconstruction() {
        try (Engine engine = Engine.defaultEngine(Map.of());
             SnapshotBuilder snapshotBuilder = SnapshotBuilder.forTable(engine, table);
             Snapshot snapshot = snapshotBuilder.withCorrelationId("").build();
             ScanBuilder scanBuilder = snapshot.scanBuilder()) {
            consumeScan(scanBuilder.withCorrelationId(""));
            assertTrue(snapshot.externalize());
            snapshot.reader().withCorrelationId("cleared").withCorrelationId("").checkpointInfo();
        }
        assertEquals(List.of(Optional.empty(), Optional.empty()), snapshotReports().stream()
            .map(r -> r.correlationId()).toList());
        List<MetricEvent.ScanMetadataCompleted> scans =
            eventsOf(MetricEvent.ScanMetadataCompleted.class);
        assertEquals(List.of(Optional.empty()), scans.stream()
            .map(r -> r.correlationId()).toList());
    }

    @Test
    void snapshotFailureRetainsCorrelationAndConsumesTheBuilder() {
        try (Engine engine = Engine.defaultEngine(Map.of());
             SnapshotBuilder builder = SnapshotBuilder.forTable(engine, table)) {
            builder.withCorrelationId("failed-build").atVersion(1000);
            assertThrows(RustException.class, builder::build);
            assertThrows(IllegalStateException.class,
                () -> builder.withCorrelationId("after-failure"));
        }
        List<MetricEvent.SnapshotBuildFailure> failures =
            eventsOf(MetricEvent.SnapshotBuildFailure.class);
        assertEquals(1, failures.size());
        assertEquals(Optional.of("failed-build"), failures.get(0).correlationId());
    }

    @Test
    void scanIdsAreIndependentFromSnapshotAndSurviveIteratorCompletion() {
        try (Engine engine = Engine.defaultEngine(Map.of());
             SnapshotBuilder snapshotBuilder = SnapshotBuilder.forTable(engine, table);
             Snapshot snapshot = snapshotBuilder.withCorrelationId("snapshot").build()) {
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                builder.withCorrelationId("replaced").withCorrelationId("scan-\u00e9");
                assertThrows(NullPointerException.class, () -> builder.withCorrelationId(null));
                consumeScan(builder);
                assertThrows(IllegalStateException.class,
                    () -> builder.withCorrelationId("after-build"));
            }
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                builder.withCorrelationId("cleared").withCorrelationId("");
                consumeScan(builder);
            }
        }
        List<MetricEvent.ScanMetadataCompleted> scans =
            eventsOf(MetricEvent.ScanMetadataCompleted.class);
        assertEquals(List.of(Optional.of("scan-\u00e9"), Optional.empty()),
            scans.stream().map(r -> r.correlationId()).toList());
        assertNotEquals(scans.get(0).operationId(), scans.get(1).operationId());
        assertNotEquals(snapshotReports().get(0).operationId(), scans.get(0).operationId());
    }

    @Test
    void concurrentSnapshotBuildersDoNotExchangeCorrelationIds() throws Exception {
        String otherTable = SnapshotTestUtils.createTwoVersionTable(tempDir.resolve("other"));
        try (var logs = Files.list(Path.of(URI.create(otherTable)).resolve("_delta_log"))) {
            for (Path log : logs.toList()) {
                Files.writeString(
                    log, Files.readString(log).replace("unified-kernel-test", "other-table-id"));
            }
        }
        SnapshotTestUtils.enableClusteringAndDomainMetadata(table);
        SnapshotTestUtils.enableClusteringAndDomainMetadata(otherTable);
        Map<String, String> paths = Map.of("request-a", table, "request-b", otherTable);
        Map<String, String> ids =
            Map.of("request-a", "unified-kernel-test", "request-b", "other-table-id");
        CyclicBarrier barrier = new CyclicBarrier(paths.size());
        List<CompletableFuture<Void>> builds =
            paths.entrySet()
                .stream()
                .map(request -> CompletableFuture.runAsync(() -> {
                    try (Engine engine = Engine.defaultEngine(Map.of());
                        SnapshotBuilder builder =
                            SnapshotBuilder.forTable(engine, request.getValue())) {
                        barrier.await(10, TimeUnit.SECONDS);
                        try (Snapshot snapshot =
                                 builder.withCorrelationId(request.getKey()).build()) {
                            assertEquals(1, snapshot.version());
                            assertEquals(ids.get(request.getKey()), snapshot.metadata().id());
                            SnapshotReader reader = snapshot.reader()
                                .withCorrelationId(request.getKey() + "-domain");
                            reader.rowTrackingHighWaterMark();
                            reader.domainMetadata();
                            reader.clusteringColumns();
                            try (ScanBuilder scan = snapshot.scanBuilder()) {
                                consumeScan(scan.withCorrelationId(request.getKey() + "-scan"));
                            }
                        }
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }))
                .toList();
        builds.forEach(build -> build.orTimeout(30, TimeUnit.SECONDS).join());
        assertEquals(List.of("request-a", "request-b"), snapshotReports().stream()
            .map(r -> r.correlationId().orElseThrow()).sorted().toList());
        List<MetricEvent.DomainMetadataLoadSuccess> domains =
            eventsOf(MetricEvent.DomainMetadataLoadSuccess.class);
        assertEquals(6, domains.size());
        domains.forEach(report -> {
            assertTrue(paths.containsKey(
                report.correlationId().orElseThrow().replace("-domain", "")));
            assertFalse(snapshotReports().stream().anyMatch(
                snapshot -> snapshot.operationId().equals(report.operationId())));
        });
        List<MetricEvent.ScanMetadataCompleted> scans =
            eventsOf(MetricEvent.ScanMetadataCompleted.class);
        assertEquals(2, scans.size());
        scans.forEach(report -> {
            assertTrue(paths.containsKey(
                report.correlationId().orElseThrow().replace("-scan", "")));
        });
    }

    @ParameterizedTest
    @CsvSource({"false,false,true", "true,false,true", "false,true,true", "false,false,false"})
    void snapshotReadersUseEachCurrentQueryAcrossThreadHandoffs(
            boolean retainedDomains, boolean inCommitTimestamps, boolean externalizeFirst)
            throws Exception {
        SnapshotTestUtils.enableClusteringAndDomainMetadata(table);
        if (retainedDomains) {
            Path crcPath = tempDir.resolve("table/_delta_log/00000000000000000001.crc");
            ObjectNode crc = (ObjectNode) new ObjectMapper().readTree(Files.readString(crcPath));
            crc.putArray("domainMetadata");
            Files.writeString(crcPath, crc.toString());
        }
        if (inCommitTimestamps) SnapshotTestUtils.enableInCommitTimestamps(table);
        var pool = Executors.newFixedThreadPool(2);
        try (Engine engine = Engine.defaultEngine(Map.of());
             SnapshotBuilder builder = SnapshotBuilder.forTable(engine, table);
             Snapshot snapshot = builder.withCorrelationId("original-query").build()) {
            EVENTS.clear();
            if (externalizeFirst) assertTrue(snapshot.externalize("original-query"));
            var captureEvents = eventsOf(MetricEvent.DomainMetadataLoadSuccess.class);
            assertEquals(retainedDomains ? 2 : 0, captureEvents.size());
            captureEvents.forEach(event ->
                assertEquals(Optional.of("original-query"), event.correlationId()));
            EVENTS.clear();
            CyclicBarrier barrier = new CyclicBarrier(2);
            List<String> requests = List.of("current-a", "current-b");
            SnapshotReader original = snapshot.reader().withCorrelationId("original-query");
            Map<String, SnapshotReader> readers = Map.of(
                "current-a", original.withCorrelationId("current-a"),
                "current-b", original.withCorrelationId("current-b"));
            assertTrue(EVENTS.isEmpty(), "reader creation must not reconstruct native state");
            var reads = requests.stream().map(request -> CompletableFuture.runAsync(() -> {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                    SnapshotReader reader = readers.get(request);
                    reader.rowTrackingHighWaterMark();
                    reader.domainMetadata();
                    reader.clusteringColumns();
                    reader.checkpointInfo();
                    assertTrue(reader.checkpointType().isEmpty());
                    reader.logSegmentStats();
                    if (inCommitTimestamps) assertEquals(12345L, reader.timestamp());
                    try (ScanBuilder builderForQuery = reader.scanBuilder();
                         Scan scan = builderForQuery.build()) {
                        assertTrue(scan.declarativeMetadataPlan(engine).isPresent());
                    }
                } catch (Exception error) {
                    throw new RuntimeException(error);
                }
            }, pool)).toList();
            reads.forEach(read -> read.orTimeout(30, TimeUnit.SECONDS).join());
            var snapshots = snapshotReports();
            var domains = eventsOf(MetricEvent.DomainMetadataLoadSuccess.class);
            var scans = eventsOf(MetricEvent.ScanPlanGenerationCompleted.class);
            for (String request : requests) {
                assertEquals(!externalizeFirst ? 0 : retainedDomains ? 2 :
                    (inCommitTimestamps ? 6 : 5), snapshots.stream()
                    .filter(e -> e.correlationId().equals(Optional.of(request))).count());
                assertEquals(retainedDomains ? 0 : 3, domains.stream()
                    .filter(e -> e.correlationId().equals(Optional.of(request))).count());
                assertEquals(1, scans.stream()
                    .filter(e -> e.correlationId().equals(Optional.of(request))).count());
            }
            assertEquals(!externalizeFirst ? 0 : retainedDomains ? 4 :
                (inCommitTimestamps ? 12 : 10), snapshots.size());
            assertEquals(retainedDomains ? 0 : 6, domains.size());
            assertEquals(2, scans.size());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void nullCorrelationIdRejectsExternalizedReadWithoutEvents() {
        try (Engine engine = Engine.defaultEngine(Map.of());
             SnapshotBuilder builder = SnapshotBuilder.forTable(engine, table);
             Snapshot snapshot = builder.build()) {
            assertTrue(snapshot.externalize());
            EVENTS.clear();
            assertThrows(NullPointerException.class,
                () -> snapshot.reader().withCorrelationId(null));
            assertTrue(EVENTS.isEmpty());
        }
    }

    private static List<MetricEvent.SnapshotBuildSuccess> snapshotReports() {
        return eventsOf(MetricEvent.SnapshotBuildSuccess.class);
    }

    private static <T extends MetricEvent> List<T> eventsOf(Class<T> type) {
        return EVENTS.stream().filter(type::isInstance).map(type::cast).toList();
    }

    private static void consumeScan(ScanBuilder builder) {
        try (Scan scan = builder.build();
             CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
            while (batches.hasNext()) {
                try (ScanMetadataBatch batch = batches.next()) {
                    assertFalse(batch.data().getFieldVectors().isEmpty());
                }
            }
        }
    }
}
