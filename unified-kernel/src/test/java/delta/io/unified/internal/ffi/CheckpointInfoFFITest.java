package delta.io.unified.internal.ffi;

import delta.io.unified.FileMeta;
import delta.io.unified.Snapshot;
import delta.io.unified.SelectedCheckpointType;
import delta.io.unified.SnapshotBuilder;
import delta.io.unified.SnapshotHint;
import delta.io.unified.SnapshotTestUtils;
import delta.io.unified.engine.Engine;
import delta.io.unified.metrics.KernelMetrics;
import delta.io.unified.metrics.MetricEvent;
import delta.io.unified.engine.PlanExecutor;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.snapshot.CheckpointKind;
import delta.io.unified.Snapshot.Protocol;
import delta.io.unified.snapshot.CheckpointMetadata;
import delta.io.unified.snapshot.CheckpointNonFileAction;
import delta.io.unified.snapshot.CheckpointInfo;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.LastCheckpointV2;
import delta.io.unified.snapshot.Sidecar;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class CheckpointInfoFFITest {
    private static final String SCHEMA = "{\"type\":\"struct\",\"fields\":[]}";
    private static final String CHECKPOINT =
        "00000000000000000001.checkpoint.11111111-1111-1111-1111-111111111111.json";
    private static final List<MetricEvent> EVENTS = new CopyOnWriteArrayList<>();
    @TempDir Path tempDir;

    @BeforeAll
    static void bindMetrics() {
        KernelMetrics.bind(EVENTS::add);
    }

    @Test
    void absentCheckpointSurvivesExternalization() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.checkpointType().isEmpty());
            assertTrue(snapshot.checkpointInfo().isEmpty());
            assertTrue(snapshot.externalize());
            assertTrue(snapshot.checkpointType().isEmpty());
            assertTrue(snapshot.checkpointInfo().isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void copiesInlineAndManifestStateBeyondNativeLifetime(boolean manifest) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        CheckpointInfo info;
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(engine, table);
             Engine planEngine = Engine.planBasedEngine(new PlanExecutor() {});
             Snapshot snapshot = checkpoint(planEngine, table, source.toSnapshotHint(), manifest)) {
            assertEquals(Optional.of(SelectedCheckpointType.V2), snapshot.checkpointType());
            info = snapshot.checkpointInfo().orElseThrow();
            EngineImpl engineImpl = (EngineImpl) planEngine;
            long nativeType = ((SnapshotImpl) snapshot).withHandle(s -> engineImpl.withHandle(e ->
                CheckpointInfoFFI.read(s, e, engineImpl, value -> value.checkpoint_type.get())
                    .orElseThrow()));
            assertEquals(snapshot.checkpointType().orElseThrow().discriminant(), nativeType);
            assertEquals(info.sizeInBytes(),
                snapshot.checkpointInfo().orElseThrow().sizeInBytes());
            assertTrue(snapshot.externalize());
            assertEquals(Optional.of(SelectedCheckpointType.V2), snapshot.checkpointType());
            assertEquals(info.sizeInBytes(),
                snapshot.checkpointInfo().orElseThrow().sizeInBytes());
        }
        if (manifest) assertEquals(SCHEMA, info.leafSchema());
        else assertTrue(info.leafSchema().contains("\"add\""));
        assertEquals(1, info.leafFileCount());
        assertEquals(manifest ? 30 : 17, info.sizeInBytes());
        assertEquals(manifest ? CheckpointKind.MANIFEST : CheckpointKind.INLINE, info.kind());
        var retained = info.lastCheckpoint();
        assertEquals(7, retained.getSize());
        assertEquals(CHECKPOINT, retained.getV2Checkpoint().orElseThrow().getPath());
    }

    @Test
    void nativeCheckpointErrorIsRetryableOnSameSnapshot() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(engine, table);
             Snapshot unsupported = checkpoint(engine, table, source.toSnapshotHint(), true)) {
            for (int attempt = 0; attempt < 2; attempt++) {
                assertThrows(RustException.class, unsupported::checkpointInfo);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "false, '', false", "true, '', false",
        "false, current-query, false", "true, current-query, false",
        "false, '', true", "true, '', true",
        "false, current-query, true", "true, current-query, true"
    })
    void nativeReadFailureRemainsRetryable(
            boolean externalize, String correlationId, boolean statsOverflow) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(engine, table)) {
            var original = source.toSnapshotHint();
            var protocol = new Protocol(3, 7, Set.of("v2Checkpoint"), Set.of("v2Checkpoint"));
            // Three signed-long file sizes can overflow the native unsigned byte total.
            var files = statsOverflow ? List.of(
                new FileMeta(table + "_delta_log/00000000000000000000.json", 0, Long.MAX_VALUE),
                new FileMeta(table + "_delta_log/00000000000000000001.json", 0, Long.MAX_VALUE),
                new FileMeta(table + "_delta_log/00000000000000000002.json", 0, Long.MAX_VALUE))
                : List.of(new FileMeta(
                    table + "_delta_log/00000000000000000001.checkpoint.parquet", 0, 1));
            long version = statsOverflow ? 2 : 1;
            var hint = new SnapshotHint(version, original.getFreshness(), files, protocol,
                original.getMetadata(), Optional.empty(), Optional.empty(),
                original.getPublicationWatermark());
            try (Snapshot snapshot = SnapshotBuilder.forTable(engine, table)
                    .withSnapshotHint(hint).build()) {
                if (externalize) assertTrue(snapshot.externalize());
                // The default engine has no declarative executor for the ambiguous checkpoint.
                for (int attempt = 0; attempt < 2; attempt++) {
                    EVENTS.clear();
                    var reader = snapshot.reader().withCorrelationId(correlationId);
                    if (statsOverflow) {
                        assertThrows(RustException.class, reader::logSegmentStats);
                    } else {
                        assertThrows(RustException.class, reader::checkpointType);
                    }
                    var builds = EVENTS.stream()
                        .filter(MetricEvent.SnapshotBuildSuccess.class::isInstance)
                        .map(MetricEvent.SnapshotBuildSuccess.class::cast).toList();
                    assertEquals(externalize ? 1 : 0, builds.size());
                    builds.forEach(event -> assertEquals(
                        Optional.of(correlationId).filter(id -> !id.isEmpty()),
                        event.correlationId()));
                }
                assertEquals(version, snapshot.version());
                assertTrue(snapshot.toSnapshotHint().getCheckpointType().isEmpty());
            }
        }
    }

    @Test
    void conversionExceptionPropagatesAndSnapshotRemainsUsable() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(engine, table);
             Engine planEngine = Engine.planBasedEngine(new PlanExecutor() {});
             Snapshot valid = checkpoint(planEngine, table, source.toSnapshotHint(), true)) {
            var failure = new IllegalStateException("checkpoint conversion failure");
            var engineImpl = (EngineImpl) planEngine;
            assertSame(failure, assertThrows(IllegalStateException.class, () ->
                ((SnapshotImpl) valid).withHandle(s -> engineImpl.withHandle(e ->
                    CheckpointInfoFFI.read(s, e, engineImpl, value -> { throw failure; })))));
            assertEquals(30, valid.checkpointInfo().orElseThrow().sizeInBytes());
        }
    }

    private Snapshot checkpoint(Engine engine, String table, SnapshotHint source,
            boolean manifest) {
        var sidecars = manifest
            ? List.of(new Sidecar("leaf.parquet", 13, 23, Optional.empty()))
            : List.<Sidecar>of();
        var action = CheckpointNonFileAction.checkpointMetadata(new CheckpointMetadata(1,
            Optional.of(Map.of("sidecarFileSchema", SCHEMA))));
        var v2 = new LastCheckpointV2(CHECKPOINT, OptionalLong.empty(), OptionalLong.empty(),
            Optional.of(sidecars), Optional.of(List.of(action)));
        var last = new LastCheckpointHint(1, 7, OptionalLong.empty(), OptionalLong.empty(),
            OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.of(v2));
        var hint = new SnapshotHint(1, source.getFreshness(),
            List.of(new FileMeta(table + "_delta_log/" + CHECKPOINT, 11, 17)),
            source.getProtocol(), source.getMetadata(), Optional.of(last), Optional.empty(),
            source.getPublicationWatermark());
        return SnapshotBuilder.forTable(engine, table).withSnapshotHint(hint).build();
    }
}
