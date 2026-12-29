package delta.io.unified;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.DeltaException;
import delta.io.unified.exceptions.KernelError;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.expressions.Expression;
import delta.io.unified.expressions.Predicate;
import delta.io.unified.expressions.Scalar;
import delta.io.unified.internal.ffi.DefaultEngineImpl;
import delta.io.unified.internal.ffi.EngineImpl;
import delta.io.unified.internal.ffi.MultithreadedExecutorConfig;
import delta.io.unified.internal.ffi.UpdateTableTransactionBuilderImpl;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class UnifiedKernelTest {
    private static final BufferAllocator ARROW_ALLOCATOR = new RootAllocator();

    @TempDir Path tempDir;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void logSegmentStatsExcludeCrcAndNeedNoIo(boolean withCrc) throws IOException {
        String tableUrl = createTwoVersionTable();
        Path log = tempDir.resolve("table/_delta_log");
        Path first = log.resolve("00000000000000000000.json");
        Path second = log.resolve("00000000000000000001.json");
        Path crc = log.resolve("00000000000000000001.crc");
        long expectedBytes = Files.size(first) + Files.size(second);
        if (!withCrc) Files.delete(crc);
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl)) {
            Files.delete(first);
            Files.delete(second);
            Files.deleteIfExists(crc);
            var expected = new Snapshot.LogSegmentStats(2, expectedBytes);
            assertEquals(expected, snapshot.logSegmentStats());
            assertEquals(expected, snapshot.logSegmentStats());
            assertEquals(1, snapshot.version());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"commits", "checkpoint", "checkpoint and commits"})
    void logSegmentStatsExcludeCheckpointFiles(String logState) throws IOException {
        Path log = Files.createDirectories(tempDir.resolve("checkpointed/_delta_log"));
        String first = "00000000000000000000.json";
        String second = "00000000000000000001.json";
        String tail = "00000000000000000002.json";
        boolean withCheckpoint = !logState.equals("commits");
        boolean withTail = logState.equals("checkpoint and commits");
        List<String> names = new ArrayList<>(List.of(first, second));
        if (withCheckpoint) {
            names.add("00000000000000000001.checkpoint.parquet");
            names.add("_last_checkpoint");
        }
        if (withTail) names.add(tail);
        for (String name : names) copyLogResource("log_checkpoint", log, name);
        long expectedCount = withCheckpoint ? 0 : 2;
        long expectedBytes = withCheckpoint ? 0 : Files.size(log.resolve(first))
                + Files.size(log.resolve(second));
        if (withTail) {
            expectedCount = 1;
            expectedBytes = Files.size(log.resolve(tail));
        }
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, log.getParent().toUri().toString())) {
            assertEquals(withTail ? 2 : 1, snapshot.version());
            assertEquals(new Snapshot.LogSegmentStats(expectedCount, expectedBytes),
                    snapshot.logSegmentStats(), logState);
            var segment = snapshot.logSegment();
            var timestamp = snapshot.timestamp();
            var schema = snapshot.schema();
            assertTrue(snapshot.externalize());
            engine.close();
            assertEquals(segment, snapshot.logSegment());
            assertEquals(new Snapshot.LogSegmentStats(expectedCount, expectedBytes),
                snapshot.logSegmentStats());
            assertEquals(timestamp, snapshot.timestamp());
            assertEquals(schema, snapshot.schema());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void logSegmentStatsCountOriginalCommitsWhileScansUseCompactions(boolean externalize)
            throws IOException {
        Path log = Files.createDirectories(tempDir.resolve("compacted/_delta_log"));
        long originalBytes = 0;
        long tailBytes = 0;
        for (int version = 0; version <= 4; version++) {
            String name = String.format("%020d.json", version);
            copyLogResource("log_compaction", log, name);
            originalBytes += Files.size(log.resolve(name));
            if (version > 2) tailBytes += Files.size(log.resolve(name));
        }
        String compaction = "00000000000000000000.00000000000000000002.compacted.json";
        copyLogResource("log_compaction", log, compaction);
        assertNotEquals(originalBytes, Files.size(log.resolve(compaction)) + tailBytes);
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, log.getParent().toUri().toString())) {
            assertEquals(4, snapshot.version());
            var expectedStats = new Snapshot.LogSegmentStats(5, originalBytes);
            assertEquals(expectedStats, snapshot.logSegmentStats());
            assertEquals(1, snapshot.logSegment().compactionFiles().size());
            var hint = snapshot.toSnapshotHint();
            assertEquals(6, hint.getLogFiles().size());
            if (externalize) assertTrue(snapshot.externalize());

            // P&M is already loaded; only scan replay can use the compaction.
            for (int version = 0; version <= 2; version++) {
                Files.delete(log.resolve(String.format("%020d.json", version)));
            }
            int selectedFiles = 0;
            try (ScanBuilder builder = snapshot.scanBuilder();
                    Scan scan = builder.build();
                    CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
                while (batches.hasNext()) {
                    ScanMetadataBatch batch = batches.next();
                    boolean[] selection = batch.selection().orElse(null);
                    for (int row = 0; row < batch.data().getRowCount(); row++) {
                        if (selection == null || selection[row]) selectedFiles++;
                    }
                }
            }
            assertEquals(5, selectedFiles);
            assertEquals(expectedStats, snapshot.logSegmentStats());
            assertEquals(hint.getProtocol(), snapshot.protocol());
            assertEquals(hint.getMetadata(), snapshot.metadata());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void logSegmentStatsRespectHandleLifetimes(boolean closeEngine) throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl)) {
            snapshot.logSegmentStats();
            if (closeEngine) engine.close();
            else snapshot.close();
            assertThrows(IllegalStateException.class, snapshot::logSegmentStats);
        }
    }

    @Test
    void createTableAtExistingPathPreservesTypedKernelError() throws IOException {
        String tableUrl = createTwoVersionTable();
        StructType schema = new StructType(List.of(
                new StructField("value", DataType.Primitive.LONG, true, Map.of())));
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = CreateTableTransactionBuilder.create(
                        engine, tableUrl, schema, "unified-kernel-test", false)) {
            RustKernelException error = assertThrows(RustKernelException.class, builder::build);
            assertEquals(KernelError.TableAlreadyExistsAtPath, error.kind());
            assertEquals(54, error.etype());
            assertEquals("Table already exists at path: " + tableUrl, error.getMessage());
            assertThrows(APIException.class, builder::build);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void createTableAcceptsExplicitIntentForAnEmptyCommit(boolean dataChange) throws IOException {
        String tableUrl = Files.createDirectory(tempDir.resolve("created")).toUri().toString();
        StructType schema = new StructType(List.of(
                new StructField("value", DataType.Primitive.LONG, true, Map.of())));
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = CreateTableTransactionBuilder.create(
                        engine, tableUrl, schema, "unified-kernel-test", dataChange);
                CreateTableTransaction transaction = builder.build()) {
            assertEquals(0, transaction.commit());
            try (Snapshot snapshot = Snapshot.load(engine, tableUrl)) {
                assertEquals(0, snapshot.version());
                assertEquals(schema, snapshot.schema());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void constructionIntentCommitsAndConsumesBuilder(boolean dataChange)
            throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl);
                UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "unified-kernel-test", "WRITE", dataChange)) {
            builder.withTransactionId("test-app", 7);
            try (BufferAllocator allocator = ARROW_ALLOCATOR.newChildAllocator(
                            "transaction-add-file", 0, Long.MAX_VALUE);
                    VectorSchemaRoot additions = addFileBatch(allocator);
                    EngineData data = EngineData.fromArrow(engine, ARROW_ALLOCATOR, additions);
                    Transaction transaction = builder.build()) {
                assertTrue(transaction.topLevelColumnDefaults().isEmpty());
                assertThrows(APIException.class, builder::build);
                assertThrows(APIException.class, () -> builder.withTransactionId("app", 1));
                transaction.addFiles(data);
                long version = transaction.commit();
                ObjectMapper mapper = new ObjectMapper();
                int addCount = 0;
                for (String action : Files.readAllLines(tempDir.resolve(
                        "table/_delta_log/" + String.format("%020d.json", version)))) {
                    JsonNode add = mapper.readTree(action).get("add");
                    if (add != null) {
                        assertEquals("builder-test.parquet", add.get("path").textValue());
                        assertEquals(dataChange, add.get("dataChange").booleanValue());
                        addCount++;
                    }
                }
                assertEquals(1, addCount);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void alterWithoutTableChangesRejectsBothIntentsAndConsumesBuilder(boolean dataChange)
            throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl);
                UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "unified-kernel-test", "ALTER TABLE", dataChange)) {
            RustKernelException error = assertThrows(RustKernelException.class, builder::build);
            assertEquals(KernelError.InvalidTransactionStateError, error.kind());
            assertEquals(
                    "Invalid transaction state: ALTER TABLE requires at least one table change",
                    error.getMessage());
            assertThrows(APIException.class, builder::build);
        }
    }

    @Test
    void closingAnAbandonedBuilderIsIdempotentAndRejectsFurtherUse() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl)) {
            UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "unified-kernel-test", "WRITE", true);
            builder.close();
            builder.close();
            assertThrows(APIException.class, () -> builder.withTransactionId("app", 1));
            assertThrows(APIException.class, builder::build);
        }
    }

    @Test
    void failedTransactionBuildConsumesTheBuilderAndCloseDoesNotReuseIt()
            throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl);
                UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "unified-kernel-test", "CREATE TABLE", true)) {
            assertThrows(RustKernelException.class, builder::build);
            assertThrows(APIException.class, builder::build);
            assertThrows(APIException.class, () -> builder.withTransactionId("app", 1));
        }
    }

    @Test
    void constructorRejectsNullOperationWithoutClosingSnapshot() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl)) {
            assertThrows(NullPointerException.class, () -> snapshot.transactionBuilder(
                    engine, "unified-kernel-test", null, true));
            assertEquals(1, snapshot.version());
        }
    }

    @Test
    void builderRetainsItsSnapshotAfterClose() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            Snapshot snapshot = Snapshot.load(engine, tableUrl);
            try (UpdateTableTransactionBuilder abandoned = snapshot.transactionBuilder(
                        engine, "unified-kernel-test", "WRITE", true);
                    UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "unified-kernel-test", "WRITE", true)) {
                snapshot.close();
                abandoned.close();
                try (Transaction transaction = builder.build()) {
                    assertTrue(transaction.topLevelColumnDefaults().isEmpty());
                }
            }
        }
    }

    @Test
    void closedEngineRejectsWithStatsWithoutConsumingBuilder() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl);
                ScanBuilder builder = snapshot.scanBuilder()) {
            engine.close();
            assertThrows(IllegalStateException.class, () -> builder.withStats(StatsOptions.all()));
            assertSame(builder,
                    builder.withPartitionValues(PartitionValuesOptions.STRING_MAP_ONLY));
            assertDoesNotThrow(builder::close);
        }
    }

    @Test
    void closedEngineRejectsBuildWithoutPreventingBuilderCleanup() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl);
                UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "unified-kernel-test", "WRITE", true)) {
            engine.close();
            assertThrows(IllegalStateException.class, builder::build);
        }
    }

    @Test
    void transactionIdAndBuildWorkAfterConstructionEngineCloses() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine configurationEngine = Engine.defaultEngine(Map.of());
                Engine executionEngine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(configurationEngine, tableUrl);
                UpdateTableTransactionBuilder builder =
                        snapshot.transactionBuilder(
                                configurationEngine, "unified-kernel-test", "WRITE", true)) {
            ((EngineImpl) executionEngine).withMaterializedHandle(tableUrl, handle -> null);
            configurationEngine.close();
            snapshot.close();
            builder.withTransactionId("after-engine-close", 7);
            try (Transaction transaction =
                    ((UpdateTableTransactionBuilderImpl) builder)
                            .buildWithEngine((EngineImpl) executionEngine)) {
                assertTrue(transaction.topLevelColumnDefaults().isEmpty());
            }
        }
    }

    @Test
    void loadsSnapshotAndReadsScanMetadata() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, tableUrl);
             ScanBuilder builder = snapshot.scanBuilder()) {
            assertEquals(1, snapshot.version());
            assertEquals(List.of("letter", "number", "a_float"),
                snapshot.schema().fields().stream().map(StructField::name).toList());
            assertEquals(snapshot.toSnapshotHint().getMetadata(), snapshot.metadata());
            assertEquals("unified-kernel-test", snapshot.metadata().id());
            assertEquals(1, snapshot.protocol().minReaderVersion());
            assertEquals(2, snapshot.protocol().minWriterVersion());
            assertEquals(new Snapshot.FileStats(2, 2), snapshot.fileStats().orElseThrow());
            Predicate predicate = new Predicate.Binary(Predicate.BinaryOp.GREATER_THAN,
                new Expression.Column(List.of("number")),
                new Expression.Literal(new Scalar.LongValue(-1)));
            try (Scan scan = builder.withSchema(snapshot.schema()).withPredicate(predicate).build();
                 Snapshot scanSnapshot = scan.snapshot();
                 CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
                assertEquals(snapshot.metadata(), scanSnapshot.metadata());
                assertEquals(snapshot.protocol(), scanSnapshot.protocol());
                assertEquals(snapshot.schema(), scan.logicalSchema());
                Map<String, ScanFile> files = new LinkedHashMap<>();
                while (batches.hasNext()) {
                    ScanMetadataBatch batch = batches.next();
                    assertTrue(batch.data().getSchema().getFields().stream()
                        .anyMatch(field -> field.getName().equals("path")));
                    assertFalse(batch.data().getSchema().getFields().stream()
                        .anyMatch(field -> field.getName().equals("add")));
                    FieldVector path = batch.data().getVector("path");
                    FieldVector size = batch.data().getVector("size");
                    FieldVector modificationTime = batch.data().getVector("modificationTime");
                    assertNotNull(path);
                    assertNotNull(size);
                    assertNotNull(modificationTime);
                    boolean[] selection = batch.selection().orElse(null);
                    if (selection != null) {
                        assertEquals(batch.data().getRowCount(), selection.length);
                    }
                    for (int row = 0; row < batch.data().getRowCount(); row++) {
                        if (selection != null && !selection[row]) continue;
                        assertNotNull(path.getObject(row), batch.data()::contentToTSVString);
                        assertNotNull(size.getObject(row), batch.data()::contentToTSVString);
                        assertNotNull(
                            modificationTime.getObject(row), batch.data()::contentToTSVString);
                        assertNull(files.put(path.getObject(row).toString(), new ScanFile(
                            ((Number) size.getObject(row)).longValue(),
                            ((Number) modificationTime.getObject(row)).longValue())));
                    }
                }
                assertEquals(Map.of(
                    "part-0.parquet", new ScanFile(1, 1),
                    "part-1.parquet", new ScanFile(1, 2)), files);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void scanSnapshotRetainsFullTableAfterSourceAndScanClose(boolean projectSchema)
            throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, tableUrl)) {
            var metadata = snapshot.metadata();
            var protocol = snapshot.protocol();
            StructType schema = snapshot.schema();
            StructType readSchema = projectSchema
                ? new StructType(List.of(schema.fields().get(0)))
                : schema;
            try (ScanBuilder builder = snapshot.scanBuilder().withSchema(readSchema)) {
                snapshot.close();
                Scan scan = builder.build();
                try (scan; Snapshot scanSnapshot = scan.snapshot()) {
                    assertEquals(1, scanSnapshot.version());
                    assertEquals(readSchema, scan.logicalSchema());
                    assertEquals(metadata, scanSnapshot.metadata());
                    assertEquals(protocol, scanSnapshot.protocol());
                    assertEquals(schema, scanSnapshot.schema());
                    try (Snapshot another = scan.snapshot()) {
                        assertNotSame(scanSnapshot, another);
                        assertEquals(metadata, another.metadata());
                    }
                    scan.close();
                    assertEquals(schema, scanSnapshot.schema());
                    assertEquals(metadata, scanSnapshot.metadata());
                    assertThrows(IllegalStateException.class, scan::snapshot);
                }
                assertThrows(IllegalStateException.class, scan::snapshot);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("protocolFeatureOrders")
    void protocolPreservesFeatureIterationOrder(List<String> readers, List<String> writers) {
        Snapshot.Protocol protocol = new Snapshot.Protocol(
            3, 7, new LinkedHashSet<>(readers), new LinkedHashSet<>(writers));

        assertIterableEquals(readers, protocol.readerFeatures());
        assertIterableEquals(writers, protocol.writerFeatures());
    }

    @Test
    void protocolFeatureSetsAreDefensiveUnmodifiableCopies() {
        Set<String> readers = new LinkedHashSet<>(List.of("deletionVectors", "columnMapping"));
        Set<String> writers = new LinkedHashSet<>(List.of("appendOnly", "invariants"));
        Snapshot.Protocol protocol = new Snapshot.Protocol(3, 7, readers, writers);

        readers.clear();
        writers.add("changeDataFeed");

        assertIterableEquals(
            List.of("deletionVectors", "columnMapping"), protocol.readerFeatures());
        assertIterableEquals(List.of("appendOnly", "invariants"), protocol.writerFeatures());
        assertThrows(UnsupportedOperationException.class,
            () -> protocol.readerFeatures().add("timestampNtz"));
        assertThrows(UnsupportedOperationException.class, () -> protocol.writerFeatures().clear());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void protocolRejectsNullFeatureSetsAndElements(boolean reader) {
        Set<String> withNull = new LinkedHashSet<>();
        withNull.add(null);

        assertThrows(NullPointerException.class, () -> new Snapshot.Protocol(
            3, 7, reader ? null : Set.of(), reader ? Set.of() : null));
        assertThrows(NullPointerException.class, () -> new Snapshot.Protocol(
            3, 7, reader ? withNull : Set.of(), reader ? Set.of() : withNull));
    }

    @ParameterizedTest
    @MethodSource("executorConfigs")
    void configuredExecutorLoadsSnapshotAndRejectsReuseAfterClose(
            MultithreadedExecutorConfig config) throws IOException {
        String tableUrl = createTwoVersionTable();
        DefaultEngineImpl engine = new DefaultEngineImpl(config);
        try (engine) {
            assertThrows(IllegalStateException.class, () -> engine.withHandle(pointer -> null));
            engine.putOption("aws.region", "us-west-2");
            try (Snapshot snapshot = Snapshot.load(engine, tableUrl)) {
                assertEquals(1, snapshot.version());
            }
        }
        assertTrue(engine.isClosed());
        assertThrows(IllegalStateException.class,
            () -> engine.withMaterializedHandle(tableUrl, pointer -> null));
    }

    private static Stream<MultithreadedExecutorConfig> executorConfigs() {
        return Stream.of(
            new MultithreadedExecutorConfig(OptionalInt.of(1), OptionalInt.of(1)),
            new MultithreadedExecutorConfig(OptionalInt.of(1), OptionalInt.empty()),
            new MultithreadedExecutorConfig(OptionalInt.empty(), OptionalInt.of(1)),
            new MultithreadedExecutorConfig(OptionalInt.empty(), OptionalInt.empty()));
    }

    @Test
    void boundedExecutorPreservesMissingTableError() {
        try (Engine engine = new DefaultEngineImpl(
                new MultithreadedExecutorConfig(OptionalInt.of(1), OptionalInt.of(1)))) {
            DeltaException error = assertThrows(DeltaException.class,
                () -> Snapshot.load(engine, tempDir.toUri().toString()));
            assertEquals("DELTA_PATH_DOES_NOT_EXIST", error.condition());
            assertEquals("42K03", error.sqlState().orElseThrow());
            assertNotNull(error.getMessage());
        }
    }

    @Test
    void missingTablePreservesTheDeltaError() {
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            DeltaException error = assertThrows(DeltaException.class,
                () -> Snapshot.load(engine, tempDir.toUri().toString()));
            assertEquals("DELTA_PATH_DOES_NOT_EXIST", error.condition());
            assertEquals("42K03", error.sqlState().orElseThrow());
            assertNotNull(error.op());
            assertNotNull(error.getMessage());
        }
    }

    @Test
    void commitFileStatusRetainsCopiedValues() {
        CommitFileStatus status = new CommitFileStatus(
            7L,
            new FileMeta(
                "s3://bucket/table/_delta_log/00000000000000000007.json", 11L, 13L));

        assertEquals(7L, status.version());
        assertEquals(
            new FileMeta(
                "s3://bucket/table/_delta_log/00000000000000000007.json", 11L, 13L),
            status.file());
        assertEquals(
            "s3://bucket/table/_delta_log/00000000000000000007.json", status.path());
        assertEquals(11L, status.modificationTime());
        assertEquals(13L, status.size());
    }

    @Test
    void commitRangesExposeCommitFileMetadata() throws IOException {
        String tableUrl = createTwoVersionTable();
        List<CommitFileStatus> files = new ArrayList<>();
        try (Engine engine = Engine.defaultEngine(Map.of());
             CommitRangeBuilder builder = CommitRangeBuilder.forTable(engine, tableUrl, 0);
             CommitRange range = builder.withEndVersion(1).build();
             CloseableIterator<CommitFileStatus> iterator = range.commitFiles()) {
            while (iterator.hasNext()) {
                files.add(iterator.next());
            }
        }

        Path logDir = tempDir.resolve("table/_delta_log");
        Path commit0 = logDir.resolve("00000000000000000000.json");
        Path commit1 = logDir.resolve("00000000000000000001.json");
        assertEquals(List.of(
            new CommitFileStatus(
                0L,
                new FileMeta(
                    commit0.toUri().toString(),
                    Files.getLastModifiedTime(commit0).toMillis(),
                    Files.size(commit0))),
            new CommitFileStatus(
                1L,
                new FileMeta(
                    commit1.toUri().toString(),
                    Files.getLastModifiedTime(commit1).toMillis(),
                    Files.size(commit1)))), files);
    }

    @Test
    void commitRangesExposeActions() throws IOException {
        String tableUrl = createTwoVersionTable();
        try (Engine engine = Engine.defaultEngine(Map.of());
             CommitRangeBuilder builder = CommitRangeBuilder.forTable(engine, tableUrl, 0);
             CommitRange range = builder.withEndVersion(1).build();
             CloseableIterator<CommitActions> commits =
                     range.commits(java.util.Set.of(CommitRange.DeltaAction.ADD))) {
            List<Long> versions = new ArrayList<>();
            Map<Long, List<String>> pathsByVersion = new LinkedHashMap<>();
            while (commits.hasNext()) {
                try (CommitActions commit = commits.next();
                     var batches = commit.actions()) {
                    versions.add(commit.version());
                    List<String> paths = new ArrayList<>();
                    int rows = 0;
                    while (batches.hasNext()) {
                        var batch = batches.next();
                        rows += batch.data().getRowCount();
                        StructVector add = (StructVector) batch.data().getVector("add");
                        assertNotNull(add);
                        FieldVector path = add.getChild("path");
                        assertNotNull(path);
                        for (int row = 0; row < batch.data().getRowCount(); row++) {
                            if (!add.isNull(row)) paths.add(path.getObject(row).toString());
                        }
                        // Prefetching must not release the previous result's Arrow data.
                        boolean more = batches.hasNext();
                        assertEquals(more, batches.hasNext());
                        assertNotNull(batch.data());
                    }
                    assertTrue(rows > 0);
                    pathsByVersion.put(commit.version(), paths);
                }
            }
            assertEquals(List.of(0L, 1L), versions);
            assertEquals(Map.of(
                0L, List.of("part-0.parquet"),
                1L, List.of("part-1.parquet")), pathsByVersion);
            IllegalStateException consumed = assertThrows(
                IllegalStateException.class, builder::build);
            assertTrue(consumed.getMessage().contains("ownership was transferred"));
        }
    }

    @Test
    void seededCommitsKeepVersionOrderAcrossBatchesAndOutliveTheirInputs() throws IOException {
        int bulkAdds = 2500;
        String tableUrl = createThreeVersionTable("seeded", bulkAdds);
        List<Long> versions = new ArrayList<>();
        Map<Long, List<String>> addsByVersion = new LinkedHashMap<>();
        Map<Long, List<String>> removesByVersion = new LinkedHashMap<>();
        Map<Long, Integer> batchesByVersion = new LinkedHashMap<>();
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            CloseableIterator<CommitActions> commits;
            try (Snapshot seed = SnapshotBuilder.forTable(engine, tableUrl).atVersion(0).build();
                 CommitRangeBuilder builder = CommitRangeBuilder.forTable(engine, tableUrl, 0);
                 CommitRange range = builder.withEndVersion(2).build()) {
                commits = range.commits(seed, Set.of(
                    CommitRange.DeltaAction.ADD, CommitRange.DeltaAction.REMOVE));
                // The iterator holds its own references; the seed stays caller-owned.
                assertFalse(seed.isClosed());
                assertEquals(0L, seed.version());
            }
            try (commits) {
                while (commits.hasNext()) {
                    try (CommitActions commit = commits.next();
                         var batches = commit.actions()) {
                        long version = commit.version();
                        versions.add(version);
                        List<String> adds = new ArrayList<>();
                        List<String> removes = new ArrayList<>();
                        int batchCount = 0;
                        while (batches.hasNext()) {
                            var data = batches.next().data();
                            batchCount++;
                            assertEquals(Set.of("add", "remove"), data.getSchema().getFields()
                                .stream().map(Field::getName).collect(Collectors.toSet()));
                            StructVector add = (StructVector) data.getVector("add");
                            StructVector remove = (StructVector) data.getVector("remove");
                            FieldVector addPath = add.getChild("path");
                            FieldVector removePath = remove.getChild("path");
                            for (int row = 0; row < data.getRowCount(); row++) {
                                if (!add.isNull(row)) adds.add(addPath.getObject(row).toString());
                                if (!remove.isNull(row)) {
                                    removes.add(removePath.getObject(row).toString());
                                }
                            }
                        }
                        addsByVersion.put(version, adds);
                        removesByVersion.put(version, removes);
                        batchesByVersion.put(version, batchCount);
                    }
                }
            }
        }

        assertEquals(List.of(0L, 1L, 2L), versions);
        List<String> bulk = new ArrayList<>();
        for (int i = 0; i < bulkAdds; i++) bulk.add(String.format("v1-%05d.parquet", i));
        assertEquals(Map.of(
            0L, List.of("v0.parquet"),
            1L, bulk,
            2L, List.of("v2.parquet")), addsByVersion);
        assertEquals(Map.of(
            0L, List.of(),
            1L, List.of("v0.parquet"),
            2L, List.of()), removesByVersion);
        assertTrue(batchesByVersion.get(1L) > 1,
            "the bulk commit must span several batches: " + batchesByVersion);
    }

    @Test
    void seededCommitsRejectMismatchedSeedsAndLeaveInputsUsable() throws IOException {
        String tableUrl = createThreeVersionTable("seeded", 1);
        String otherTableUrl = createThreeVersionTable("other", 1);
        Set<CommitRange.DeltaAction> adds = Set.of(CommitRange.DeltaAction.ADD);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot wrongVersion =
                 SnapshotBuilder.forTable(engine, tableUrl).atVersion(1).build();
             Snapshot wrongTable =
                 SnapshotBuilder.forTable(engine, otherTableUrl).atVersion(0).build();
             CommitRangeBuilder builder = CommitRangeBuilder.forTable(engine, tableUrl, 0);
             CommitRange range = builder.withEndVersion(2).build()) {
            for (Snapshot seed : List.of(wrongVersion, wrongTable)) {
                RustKernelException error = assertThrows(
                    RustKernelException.class, () -> range.commits(seed, adds));
                assertEquals(KernelError.CommitRangeError, error.kind());
                assertFalse(seed.isClosed());
            }
            assertThrows(IllegalArgumentException.class,
                () -> range.commits(wrongVersion, Set.of()));

            Snapshot closed = SnapshotBuilder.forTable(engine, tableUrl).atVersion(0).build();
            closed.close();
            assertThrows(IllegalStateException.class, () -> range.commits(closed, adds));
            assertThrows(NullPointerException.class, () -> range.commits(null, adds));

            List<Long> versions = new ArrayList<>();
            try (CloseableIterator<CommitActions> commits = range.commits(adds)) {
                while (commits.hasNext()) {
                    try (CommitActions commit = commits.next()) {
                        versions.add(commit.version());
                    }
                }
            }
            assertEquals(List.of(0L, 1L, 2L), versions,
                "failed seeded calls must leave the unseeded API usable");
        }
    }

    @Test
    void seededCommitsRequireValidatedRanges() throws IOException {
        String tableUrl = createThreeVersionTable("seeded", 1);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot seed = SnapshotBuilder.forTable(engine, tableUrl).atVersion(0).build();
             CommitRangeBuilder builder = CommitRangeBuilder.forTable(engine, tableUrl, 0);
             CommitRange range = builder.withEndVersion(2)
                 .withCommitRangeValidation(false).build()) {
            RustKernelException error = assertThrows(RustKernelException.class,
                () -> range.commits(seed, Set.of(CommitRange.DeltaAction.ADD)));
            assertEquals(KernelError.CommitRangeError, error.kind());
        }
    }

    @Test
    void seededCommitsFromLaterStartValidateProtocolChangesInRange() throws IOException {
        String tableUrl = createThreeVersionTable("seeded", 1);
        Set<CommitRange.DeltaAction> adds = Set.of(CommitRange.DeltaAction.ADD);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot seed = SnapshotBuilder.forTable(engine, tableUrl).atVersion(1).build()) {
            Files.writeString(tempDir.resolve("seeded/_delta_log/00000000000000000003.json"),
                "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,"
                    + "\"readerFeatures\":[\"notARealFeature\"],"
                    + "\"writerFeatures\":[\"notARealFeature\"]}}\n",
                StandardCharsets.UTF_8);
            try (CommitRangeBuilder builder = CommitRangeBuilder.forTable(engine, tableUrl, 1);
                 CommitRange range = builder.withEndVersion(3).build();
                 CloseableIterator<CommitActions> commits = range.commits(seed, adds)) {
                List<Long> versions = new ArrayList<>();
                RustKernelException error = assertThrows(RustKernelException.class, () -> {
                    while (commits.hasNext()) {
                        try (CommitActions commit = commits.next()) {
                            versions.add(commit.version());
                        }
                    }
                });
                assertEquals(List.of(1L, 2L), versions);
                assertEquals(KernelError.UnsupportedError, error.kind(), error.getMessage());
            }
        }
    }

    @Test
    void seededCommitsAcceptExternalizedSeed() throws IOException {
        String tableUrl = createThreeVersionTable("seeded", 1);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot seed = SnapshotBuilder.forTable(engine, tableUrl).atVersion(0).build();
             CommitRangeBuilder builder = CommitRangeBuilder.forTable(engine, tableUrl, 0);
             CommitRange range = builder.withEndVersion(2).build()) {
            assertTrue(seed.externalize());
            try (CloseableIterator<CommitActions> commits =
                    range.commits(seed, Set.of(CommitRange.DeltaAction.ADD))) {
                seed.close();
                List<Long> versions = new ArrayList<>();
                while (commits.hasNext()) {
                    try (CommitActions commit = commits.next()) {
                        versions.add(commit.version());
                    }
                }
                assertEquals(List.of(0L, 1L, 2L), versions);
            }
        }
    }

    @Test
    void invalidRangeVersionFailsBeforeEngineMaterialization() {
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            assertThrows(IllegalArgumentException.class,
                () -> CommitRangeBuilder.forTable(engine, "not a URL", -1));
        }
    }

    @Test
    void unknownErrorDiscriminantsAreNotLost() {
        RustKernelException error = new RustKernelException("future_op", 12345, "future error");
        assertEquals(12345, error.etype());
        assertEquals(KernelError.UNRECOGNIZED, error.kind());
        assertEquals("future error", error.getMessage());
    }

    @Test
    void fieldMetadataOwnsNestedJsonValuesIncludingNull() {
        List<Object> values = new ArrayList<>();
        values.add(null);
        values.add(3L);
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("values", values);
        StructField field = new StructField("field", DataType.Primitive.STRING,
            true, Map.of("json", nested));
        values.clear();
        nested.clear();
        Map<?, ?> copied = (Map<?, ?>) field.metadata().get("json");
        List<?> copiedValues = (List<?>) copied.get("values");
        assertEquals(2, copiedValues.size());
        assertNull(copiedValues.get(0));
        assertEquals(3L, copiedValues.get(1));
        assertThrows(UnsupportedOperationException.class, copiedValues::clear);
        assertThrows(UnsupportedOperationException.class, copied::clear);
        assertThrows(IllegalArgumentException.class, () -> new StructField(
            "field", DataType.Primitive.STRING, true, Map.of("invalid", new Object())));
    }

    private static VectorSchemaRoot addFileBatch(BufferAllocator allocator) {
        FieldType integerType = FieldType.notNullable(new ArrowType.Int(64, true));
        Field partitionValues = new Field("partitionValues",
                FieldType.nullable(new ArrowType.Map(false)),
                List.of(new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE),
                        List.of(new Field("key",
                                        FieldType.notNullable(ArrowType.Utf8.INSTANCE), null),
                                new Field("value",
                                        FieldType.nullable(ArrowType.Utf8.INSTANCE), null)))));
        Schema schema = new Schema(List.of(
                new Field("path", FieldType.notNullable(ArrowType.LargeUtf8.INSTANCE), null),
                partitionValues,
                new Field("size", integerType, null),
                new Field("modificationTime", integerType, null),
                new Field("stats", FieldType.nullable(ArrowType.Struct.INSTANCE),
                        List.of(new Field("numRecords",
                                FieldType.nullable(new ArrowType.Int(64, true)), null)))));
        VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
        root.allocateNew();
        ((LargeVarCharVector) root.getVector("path")).setSafe(
                0, "builder-test.parquet".getBytes(StandardCharsets.UTF_8));
        ((BigIntVector) root.getVector("size")).setSafe(0, 1);
        ((BigIntVector) root.getVector("modificationTime")).setSafe(0, 1);
        MapVector partitions = (MapVector) root.getVector("partitionValues");
        partitions.startNewValue(0);
        partitions.endValue(0, 0);
        StructVector stats = (StructVector) root.getVector("stats");
        stats.setIndexDefined(0);
        ((BigIntVector) stats.getChild("numRecords")).setSafe(0, 1);
        root.setRowCount(1);
        return root;
    }

    private static Stream<Arguments> protocolFeatureOrders() {
        return Stream.of(
            Arguments.of(List.of(), List.of()),
            Arguments.of(
                List.of("deletionVectors", "columnMapping"),
                List.of("deletionVectors", "columnMapping", "appendOnly", "invariants")),
            Arguments.of(
                List.of("columnMapping", "deletionVectors"),
                List.of("invariants", "appendOnly", "columnMapping", "deletionVectors")));
    }

    private void copyLogResource(String fixture, Path log, String name) throws IOException {
        String resource = "/" + fixture + "/_delta_log/" + name;
        try (var input = getClass().getResourceAsStream(resource)) {
            assertNotNull(input, resource);
            Files.copy(input, log.resolve(name));
        }
    }

    private String createTwoVersionTable() throws IOException {
        return SnapshotTestUtils.createTwoVersionTable(tempDir);
    }

    private String createThreeVersionTable(String name, int bulkAdds) throws IOException {
        return SnapshotTestUtils.createThreeVersionTable(tempDir.resolve(name), bulkAdds);
    }

    private record ScanFile(long size, long modificationTime) {}
}
