package delta.io.unified.internal.ffi;

import delta.io.unified.Snapshot;
import delta.io.unified.FileMeta;
import delta.io.unified.SelectedCheckpointType;
import delta.io.unified.SnapshotHint;
import delta.io.unified.SnapshotTestUtils;
import delta.io.unified.engine.Engine;
import delta.io.unified.engine.PlanExecutor;
import delta.io.unified.engine.PlanExecutorCapabilities;
import delta.io.unified.exceptions.APIException;
import delta.io.unified.snapshot.Crc;
import delta.io.unified.snapshot.Metadata;
import java.util.stream.Stream;
import java.util.Arrays;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class SnapshotExternalizationFFITest {
    @TempDir Path tempDir;

    @ParameterizedTest
    @ValueSource(strings = {"complete", "partial", "absent", "ictWithoutCrc",
        "mixedSchemaMetadata", "unsignedSchemaMetadata", "partialSystemDomains"})
    void externalizationCapturesOnlyRetainedStateWithoutIo(String state) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine loadingEngine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(loadingEngine, table)) {
            var exported = source.toSnapshotHint();
            var metadata = exported.getMetadata();
            var protocol = exported.getProtocol();
            var crc = exported.getCrc();
            if (state.equals("absent") || state.equals("ictWithoutCrc")) {
                crc = Optional.empty();
            } else if (state.equals("complete")) {
                crc = Optional.of(Crc.builder(exported.getVersion())
                    .withMetadata(metadata).withProtocol(protocol)
                    .withFileStats(crc.orElseThrow().getFileStatsState())
                    .withSetTransactions(new Crc.SetTransactionState(
                        Crc.CollectionStateKind.COMPLETE, List.of()))
                    .withDomainMetadata(new Crc.DomainMetadataState(
                        Crc.CollectionStateKind.COMPLETE,
                        List.of(new Snapshot.DomainMetadata("user", "opaque config", false))))
                    .build());
            }
            if (state.equals("ictWithoutCrc")) {
                var configuration = new HashMap<>(metadata.configuration());
                configuration.put("delta.enableInCommitTimestamps", "true");
                metadata = new Metadata(metadata.id(), metadata.name(), metadata.description(),
                    metadata.formatProvider(), metadata.formatOptions(), metadata.schemaString(),
                    metadata.partitionColumns(), metadata.createdTime(), configuration);
                var features = new HashSet<>(protocol.writerFeatures());
                features.add("inCommitTimestamp");
                protocol = new Snapshot.Protocol(protocol.minReaderVersion(), 7,
                    protocol.readerFeatures(), features);
            }
            boolean unsupportedSchema = state.endsWith("SchemaMetadata");
            if (unsupportedSchema) {
                String value = state.equals("mixedSchemaMetadata")
                    ? "[1,true]" : "9223372036854775808";
                String schema = metadata.schemaString().replace("\"metadata\":{}",
                    "\"metadata\":{\"custom\":" + value + "}");
                metadata = new Metadata(metadata.id(), metadata.name(), metadata.description(),
                    metadata.formatProvider(), metadata.formatOptions(), schema,
                    metadata.partitionColumns(), metadata.createdTime(), metadata.configuration());
                crc = Optional.empty();
            }
            if (state.equals("partialSystemDomains")) {
                protocol = new Snapshot.Protocol(1, 7, protocol.readerFeatures(),
                    Set.of("clustering", "domainMetadata"));
                crc = Optional.of(Crc.builder(exported.getVersion())
                    .withMetadata(metadata).withProtocol(protocol)
                    .withFileStats(crc.orElseThrow().getFileStatsState())
                    .withSetTransactions(new Crc.SetTransactionState(
                        Crc.CollectionStateKind.PARTIAL, List.of()))
                    .withDomainMetadata(new Crc.DomainMetadataState(
                        Crc.CollectionStateKind.PARTIAL, List.of(
                            new Snapshot.DomainMetadata("delta.rowTracking",
                                "{\"rowIdHighWaterMark\":5}", false),
                            new Snapshot.DomainMetadata("delta.clustering",
                                "{\"clusteringColumns\":[[\"number\"]]}", false))))
                    .build());
            }
            var input = new SnapshotHint(exported.getVersion(), exported.getFreshness(),
                exported.getLogFiles(), protocol, metadata, exported.getLastCheckpoint(), crc,
                exported.getPublicationWatermark());
            AtomicInteger ioAttempts = new AtomicInteger();
            PlanExecutor executor = (PlanExecutor) Proxy.newProxyInstance(
                PlanExecutor.class.getClassLoader(), new Class<?>[] {PlanExecutor.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("capabilities")) {
                        return PlanExecutorCapabilities.IoOnly;
                    }
                    ioAttempts.incrementAndGet();
                    throw new UnsupportedOperationException("Unexpected I/O: " + method.getName());
                });
            try (Engine engine = Engine.planBasedEngine(executor);
                 Snapshot snapshot = reconstruct(table, input, engine)) {
                assertEquals(0, ioAttempts.get());
                if (unsupportedSchema) assertThrows(APIException.class, snapshot::schema);
                assertTrue(snapshot.externalize());
                assertEquals(0, ioAttempts.get(), "externalize must not attempt I/O");
                var actual = snapshot.toSnapshotHint();
                assertEquals(input.getLogFiles(), actual.getLogFiles());
                assertEquals(input.getMetadata(), actual.getMetadata());
                assertEquals(input.getPublicationWatermark(), actual.getPublicationWatermark());
                assertEquals(input.getCrc().isPresent(), actual.getCrc().isPresent());
                if (input.getCrc().isPresent()) {
                    assertEquals(input.getCrc().get().getDomainMetadataState().getKind(),
                        actual.getCrc().orElseThrow().getDomainMetadataState().getKind());
                }
                if (unsupportedSchema) {
                    assertThrows(APIException.class, snapshot::schema);
                } else {
                    assertEquals(source.schema(), snapshot.schema());
                }
                assertEquals(source.logSegment(), snapshot.logSegment());
                if (state.equals("complete")) {
                    assertEquals(Optional.of("opaque config"), snapshot.domainMetadata("user"));
                    assertEquals(Optional.empty(), snapshot.domainMetadata("missing"));
                    assertEquals(1, snapshot.domainMetadata().size());
                }
                if (state.equals("partialSystemDomains")) {
                    engine.close();
                    assertEquals(OptionalLong.of(5), snapshot.rowTrackingHighWaterMark());
                    assertEquals(List.of("number"),
                        snapshot.clusteringColumns().orElseThrow().get(0).logicalName());
                }
                assertEquals(0, ioAttempts.get());
                if (state.equals("ictWithoutCrc")) {
                    assertThrows(RuntimeException.class, snapshot::timestamp);
                    assertTrue(ioAttempts.get() > 0, "missing ICT must stay lazy");
                }
            }
        }
    }

    @Test
    void indeterminateCrcStatsMatchNativeBeforeAnyInternalizingAccessor() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(engine, table)) {
            var hint = source.toSnapshotHint();
            var crc = Crc.builder(hint.getVersion())
                .withMetadata(hint.getMetadata()).withProtocol(hint.getProtocol())
                .withFileStats(Crc.FileStatsState.indeterminate())
                .withSetTransactions(new Crc.SetTransactionState(
                    Crc.CollectionStateKind.PARTIAL,
                    List.of()))
                .withDomainMetadata(new Crc.DomainMetadataState(
                    Crc.CollectionStateKind.PARTIAL,
                    List.of())).build();
            var input = new SnapshotHint(hint.getVersion(), hint.getFreshness(), hint.getLogFiles(),
                hint.getProtocol(), hint.getMetadata(), hint.getLastCheckpoint(), Optional.of(crc),
                hint.getPublicationWatermark());
            try (Snapshot snapshot = reconstruct(table, input, engine)) {
                assertTrue(snapshot.fileStats().isEmpty());
                var histogram = snapshot.fileSizeHistogram();
                assertTrue(snapshot.externalize());
                assertTrue(snapshot.fileStats().isEmpty());
                assertEquals(histogram, snapshot.fileSizeHistogram());
                assertEquals(Crc.FileStatsStateKind.INDETERMINATE,
                    snapshot.toSnapshotHint().getCrc().orElseThrow()
                        .getFileStatsState().getKind());
            }
        }
    }

    @Test
    void failedHintCallbackPreservesSnapshot() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            SnapshotImpl impl = (SnapshotImpl) snapshot;
            IllegalArgumentException failure = new IllegalArgumentException("conversion failed");
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> impl.withSnapshotHint(hint -> { throw failure; })));
            snapshot.externalize();
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> impl.withSnapshotHint(hint -> { throw failure; })));
            assertFalse(snapshot.isClosed());
            snapshot.internalize();
            snapshot.timestamp();
        }
    }

    private enum CheckpointLayout {
        NONE(List.of(), Optional.empty(), Optional.empty()),
        CLASSIC(List.of(".parquet"), Optional.empty(), Optional.of(SelectedCheckpointType.V1)),
        MULTIPART(List.of(".0000000001.0000000002.parquet", ".0000000002.0000000002.parquet"),
            Optional.of(SelectedCheckpointType.V1), Optional.of(SelectedCheckpointType.V1)),
        UUID(List.of(".550e8400-e29b-41d4-a716-446655440000.parquet"),
            Optional.of(SelectedCheckpointType.V2), Optional.of(SelectedCheckpointType.V2));

        final List<String> suffixes;
        final Optional<SelectedCheckpointType> hintedType;
        final Optional<SelectedCheckpointType> expectedType;

        CheckpointLayout(List<String> suffixes, Optional<SelectedCheckpointType> hintedType,
                Optional<SelectedCheckpointType> expectedType) {
            this.suffixes = suffixes;
            this.hintedType = hintedType;
            this.expectedType = expectedType;
        }
    }

    private static Stream<Arguments> borrowedHintCases() {
        return Arrays.stream(CheckpointLayout.values()).flatMap(layout ->
            Stream.of(Arguments.of(false, layout), Arguments.of(true, layout)));
    }

    @ParameterizedTest
    @MethodSource("borrowedHintCases")
    void borrowedHintRoundTripPreservesResidencyAndCheckpointType(
            boolean externalize, CheckpointLayout checkpoint)
            throws Exception {
        // Given a hint with no checkpoint, a protocol-inferred classic type, or a known type.
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(engine, table)) {
            var original = source.toSnapshotHint();
            var type = checkpoint.expectedType;
            String prefix = table + "_delta_log/00000000000000000001.checkpoint";
            List<FileMeta> files = checkpoint.suffixes.isEmpty() ? original.getLogFiles()
                : checkpoint.suffixes.stream().map(suffix -> new FileMeta(prefix + suffix, 0, 1))
                    .toList();
            var input = new SnapshotHint(original.getVersion(), original.getFreshness(), files,
                original.getProtocol(), original.getMetadata(), original.getLastCheckpoint(),
                original.getCrc(), original.getPublicationWatermark())
                .withCheckpointType(checkpoint.hintedType);
            try (Snapshot snapshot = reconstruct(table, input, engine)) {
                assertEquals(type, snapshot.checkpointType());
                // When the hint crosses the native boundary in either residency state.
                if (externalize) assertTrue(snapshot.externalize());
                var impl = (SnapshotImpl) snapshot;
                var expected = snapshot.toSnapshotHint();
                var converted = impl.withSnapshotHint(SnapshotHintConverter::fromFfi);
                // Then snapshot fields and the checkpoint observation survive the native copy.
                assertEquals(expected.getVersion(), converted.getVersion());
                assertEquals(expected.getFreshness(), converted.getFreshness());
                assertEquals(expected.getMetadata(), converted.getMetadata());
                assertEquals(expected.getProtocol(), converted.getProtocol());
                assertEquals(expected.getLogFiles(), converted.getLogFiles());
                assertEquals(
                    expected.getPublicationWatermark(), converted.getPublicationWatermark());
                assertEquals(type, converted.getCheckpointType());
                assertEquals(expected.getCrc().orElseThrow().getAllFiles(),
                    converted.getCrc().orElseThrow().getAllFiles());
                assertEquals(3, snapshot.schema().fields().size());
                if (externalize) {
                    assertEquals(expected.getLogFiles(), snapshot.toSnapshotHint().getLogFiles());
                    snapshot.internalize();
                    assertEquals(type, snapshot.checkpointType());
                    assertTrue(snapshot.externalize());
                }
                // Captured externalized fields do not require an open engine; native access does.
                engine.close();
                if (externalize) assertEquals(type, snapshot.checkpointType());
                else assertThrows(IllegalStateException.class, snapshot::checkpointType);
            }
        }
    }

    private static Snapshot reconstruct(String root, SnapshotHint hint, Engine engine) {
        try (var owner = SnapshotExternalizationFFI.reconstructSnapshot(
                root, hint, (EngineImpl) engine, "")) {
            var pointer = owner.consume(Function.identity());
            return SnapshotImpl.fromOwnedPointer(root, (EngineImpl) engine, pointer);
        }
    }
}
