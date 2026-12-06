package delta.io.unified;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.HandleAccess;
import delta.io.unified.metrics.KernelMetrics;
import delta.io.unified.metrics.MetricEvent;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotLifecycleMetricsTest {
    private static final List<MetricEvent> EVENTS = new CopyOnWriteArrayList<>();
    private static final MetricEvent EXT = new MetricEvent.SnapshotExternalized();
    private static final MetricEvent INT = new MetricEvent.SnapshotInternalized();
    private static volatile Consumer<MetricEvent> eventObserver = event -> {};
    @TempDir Path tempDir;
    private String table;

    @BeforeAll
    static void bindMetrics() {
        KernelMetrics.bind(event -> {
            if (event instanceof MetricEvent.WrapperEvent) {
                EVENTS.add(event);
                eventObserver.accept(event);
            }
        });
    }

    @BeforeEach
    void prepareTable() throws Exception {
        EVENTS.clear();
        eventObserver = event -> {};
        table = SnapshotTestUtils.createTwoVersionTable(tempDir);
    }

    @Test
    void countsTransitionsButNotNoOpsOrBusyAttempts() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            snapshot.internalize();
            assertTrue(EVENTS.isEmpty());
            assertTrue(snapshot.externalize());
            assertTrue(snapshot.externalize());
            assertEquals(List.of(EXT), EVENTS);
            int fields = snapshot.internalize(resident -> {
                assertFalse(resident.externalize());
                assertFalse(CompletableFuture.supplyAsync(resident::externalize)
                    .orTimeout(5, TimeUnit.SECONDS).join());
                return resident.schema().fields().size();
            });
            assertEquals(3, fields);
            snapshot.internalize();
            snapshot.internalize(Snapshot::version);
            assertEquals(List.of(EXT, INT), EVENTS);
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                // Releasing this wrapper can leave an independent native owner alive.
                assertTrue(snapshot.externalize());
                try (Scan scan = builder.build()) {
                    assertEquals(3, scan.logicalSchema().fields().size());
                }
            }
            assertEquals(List.of(EXT, INT, EXT), EVENTS);
        }
        assertEquals(3, EVENTS.size());
    }

    @Test
    void failedExportEmitsNoLifecycleEvent() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            engine.close();
            assertThrows(IllegalStateException.class, snapshot::externalize);
            assertTrue(EVENTS.isEmpty());
            assertEquals(3, snapshot.schema().fields().size());
        }
    }

    @Test
    void failedReconstructionEmitsNoInternalizationEvent() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            engine.close();
            assertThrows(IllegalStateException.class, snapshot::internalize);
            assertTrue(snapshot.externalize());
            assertEquals(List.of(EXT), EVENTS);
        }
    }

    @Test
    void temporaryAccessCountsTransitionsWithoutCountingHintOrResidentReads() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                assertEquals(3, snapshot.schema().fields().size());
                assertTrue(EVENTS.isEmpty());
            }
            assertTrue(snapshot.externalize());
            SnapshotHint retained = snapshot.toSnapshotHint();
            assertEquals(3, snapshot.schema().fields().size());
            assertTrue(snapshot.externalize());
            assertEquals(List.of(EXT), EVENTS);
            try (ScanBuilder builder = snapshot.scanBuilder();
                 Scan scan = builder.build()) {
                SnapshotTestUtils.assertHintFieldsEqual(retained, snapshot.toSnapshotHint());
                assertEquals(3, scan.logicalSchema().fields().size());
            }
            assertEquals(List.of(EXT, INT, EXT), EVENTS);
        }
    }

    @Test
    void failedTemporaryReconstructionEmitsNoLifecycleEvent() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            SnapshotHint retained = snapshot.toSnapshotHint();
            engine.close();
            assertThrows(IllegalStateException.class,
                () -> ((HandleAccess) snapshot).withHandle(pointer -> null));
            SnapshotTestUtils.assertHintFieldsEqual(retained, snapshot.toSnapshotHint());
            assertEquals(List.of(EXT), EVENTS);
        }
    }

    @Test
    void failedTemporaryOperationStillCountsBothTransitions() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            SnapshotHint retained = snapshot.toSnapshotHint();
            IllegalArgumentException failure = new IllegalArgumentException("operation failed");
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> ((HandleAccess) snapshot).withHandle(pointer -> { throw failure; })));
            SnapshotTestUtils.assertHintFieldsEqual(retained, snapshot.toSnapshotHint());
            assertEquals(List.of(EXT, INT, EXT), EVENTS);
        }
    }

    @Test
    void temporaryLifecycleConsumersRunOutsideOutermostSnapshotLock() throws Exception {
        Files.delete(tempDir.resolve("table/_delta_log/00000000000000000001.crc"));
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            AtomicInteger completed = new AtomicInteger();
            eventObserver = event -> {
                CompletableFuture.supplyAsync(snapshot::toSnapshotHint)
                    .orTimeout(5, TimeUnit.SECONDS).join();
                completed.incrementAndGet();
            };
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                assertEquals(3, snapshot.schema().fields().size());
            }
            assertEquals(Optional.empty(), snapshot.transactionVersion("absent"));
            assertEquals(4, completed.get());
            assertEquals(List.of(EXT, INT, EXT, INT, EXT), EVENTS);
        } finally {
            eventObserver = event -> {};
        }
    }

    @Test
    void consumerFailureDoesNotChangeSnapshotLifecycle() throws Exception {
        assertConsumerFailureIsIsolated(event -> {
            throw new IllegalStateException("test consumer failure");
        });
    }

    @Test
    void consumerErrorDoesNotChangeSnapshotLifecycle() throws Exception {
        assertConsumerFailureIsIsolated(event -> {
            throw new LinkageError("test consumer error");
        });
    }

    private void assertConsumerFailureIsIsolated(Consumer<MetricEvent> consumer) throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            eventObserver = consumer;
            assertTrue(snapshot.externalize());
            assertDoesNotThrow(() -> { snapshot.internalize(); });
            assertEquals(3, snapshot.schema().fields().size());
            assertEquals(List.of(EXT, INT), EVENTS);
            assertTrue(snapshot.externalize());
            assertDoesNotThrow(() -> {
                try (ScanBuilder builder = snapshot.scanBuilder()) {
                    assertEquals(3, snapshot.schema().fields().size());
                }
            });
            assertEquals(List.of(EXT, INT, EXT, INT, EXT), EVENTS);
        } finally {
            eventObserver = event -> {};
        }
    }

    @Test
    void failedProtectedOperationStillCountsInternalization() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            IllegalArgumentException failure = new IllegalArgumentException("operation failed");
            assertEquals(failure, assertThrows(IllegalArgumentException.class,
                () -> snapshot.internalize(resident -> { throw failure; })));
            assertEquals(3, snapshot.schema().fields().size());
            snapshot.internalize();
            assertEquals(List.of(EXT, INT), EVENTS);
        }
    }

    @Test
    void rejectedRebindKeepsLifecycleEventsOnOriginalConsumer() throws Exception {
        AtomicInteger replacementEvents = new AtomicInteger();
        assertThrows(IllegalStateException.class,
            () -> KernelMetrics.bind(event -> replacementEvents.incrementAndGet()));
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            snapshot.internalize();
            assertEquals(List.of(EXT, INT), EVENTS);
            assertEquals(0, replacementEvents.get());
        }
    }

    @Test
    void lifecycleConsumersRunOutsideSnapshotLock() throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            AtomicInteger completed = new AtomicInteger();
            eventObserver = event -> {
                CompletableFuture.supplyAsync(snapshot::toSnapshotHint)
                    .orTimeout(5, TimeUnit.SECONDS).join();
                completed.incrementAndGet();
            };
            assertTrue(snapshot.externalize());
            snapshot.internalize();
            assertTrue(snapshot.externalize());
            snapshot.internalize(Snapshot::version);
            assertEquals(4, completed.get());
            assertEquals(List.of(EXT, INT, EXT, INT), EVENTS);
        } finally {
            eventObserver = event -> {};
        }
    }
}
