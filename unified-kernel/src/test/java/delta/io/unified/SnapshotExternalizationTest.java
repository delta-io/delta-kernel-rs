package delta.io.unified;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.SnapshotImpl;
import delta.io.unified.internal.ffi.FfiRuntime;
import delta.io.unified.internal.ffi.EngineImpl;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.exceptions.KernelError;
import java.util.function.Consumer;
import java.util.function.Function;
import jnr.ffi.Pointer;
import static org.junit.jupiter.api.Assertions.*;

class SnapshotExternalizationTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    @TempDir Path tempDir;

    private void editLatestCrc(Consumer<ObjectNode> edit) throws IOException {
        Path path = tempDir.resolve("table/_delta_log/00000000000000000001.crc");
        ObjectNode crc = (ObjectNode) JSON.readTree(Files.readString(path));
        edit.accept(crc);
        Files.writeString(path, crc.toString());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void compactedHintsPreserveMissingOriginalErrors(boolean externalize) throws Exception {
        // GIVEN: a hint containing a compaction without its original commit inventory or CRC.
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Path log = tempDir.resolve("table/_delta_log");
        Files.delete(log.resolve("00000000000000000001.crc"));
        Path compaction = log.resolve("00000000000000000000.00000000000000000001.compacted.json");
        Files.writeString(compaction,
            Files.readString(log.resolve("00000000000000000000.json"))
                + Files.readString(log.resolve("00000000000000000001.json")));
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot source = Snapshot.load(engine, table)) {
            var exported = source.toSnapshotHint();
            var hint = new SnapshotHint(1, exported.getFreshness(), List.of(new FileMeta(
                compaction.toUri().toString(), 99, Files.size(compaction))),
                exported.getProtocol(), exported.getMetadata(), Optional.empty(),
                Optional.empty());
            try (var builder = SnapshotBuilder.forTable(engine, table);
                 var snapshot = builder.withSnapshotHint(hint).build()) {
                var retained = snapshot.toSnapshotHint();
                // WHEN: metadata getters run before or after externalizing the snapshot.
                if (externalize) assertTrue(snapshot.externalize());
                for (Executable read : List.<Executable>of(
                        snapshot::timestamp,
                        snapshot::logSegmentStats,
                        snapshot::domainMetadata,
                        () -> snapshot.domainMetadata("user.domain"),
                        () -> snapshot.transactionVersion("app"))) {
                    // THEN: the native error survives without rediscovering original commits.
                    var error = assertThrows(RustKernelException.class, read);
                    assertEquals(KernelError.OriginalCommitsUnavailable, error.kind());
                }
                assertEquals(1, snapshot.version());
                SnapshotTestUtils.assertHintFieldsEqual(retained, snapshot.toSnapshotHint());
            }
        }
    }

    @Test
    void domainReplayDoesNotEnrichHintOrCacheResults() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Files.delete(tempDir.resolve("table/_delta_log/00000000000000000001.crc"));
        Files.writeString(tempDir.resolve("table/_delta_log/00000000000000000001.json"),
            "{\"domainMetadata\":{\"domain\":\"user.domain\",\"configuration\":\"{}\","
                + "\"removed\":false}}\n", java.nio.file.StandardOpenOption.APPEND);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var expected = snapshot.domainMetadata("user.domain");
            assertEquals(Optional.of("{}"), expected);
            assertTrue(snapshot.externalize());
            var hint = snapshot.toSnapshotHint();
            snapshot.domainMetadata();
            SnapshotTestUtils.assertHintFieldsEqual(hint, snapshot.toSnapshotHint());
            assertNull(field(snapshot, "snapshotHandle"));
            engine.close();
            assertThrows(IllegalStateException.class,
                () -> snapshot.domainMetadata("user.domain"));
            assertThrows(IllegalStateException.class, () -> snapshot.domainMetadata("missing"));
            assertThrows(IllegalStateException.class, snapshot::domainMetadata);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retainedClusteringUsesMappingOnlyWhenProtocolSupportsIt(boolean mapped) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            var protocol = (ObjectNode) crc.get("protocol");
            protocol.put("minReaderVersion", 3).put("minWriterVersion", 7);
            var readers = protocol.putArray("readerFeatures");
            var writers = protocol.putArray("writerFeatures")
                .add("clustering").add("domainMetadata");
            if (mapped) { readers.add("columnMapping"); writers.add("columnMapping"); }
            var metadata = (ObjectNode) crc.get("metadata");
            ((ObjectNode) metadata.get("configuration")).put("delta.columnMapping.mode", "name")
                .put("delta.columnMapping.maxColumnId", "3");
            var schema = assertDoesNotThrow(() ->
                JSON.readTree(metadata.get("schemaString").asText()));
            String[] names = {"number", "physical_number", "physical_float"};
            for (int i = 0; i < 3; i++) {
                ((ObjectNode) schema.get("fields").get(i)).putObject("metadata")
                    .put("delta.columnMapping.id", i + 1)
                    .put("delta.columnMapping.physicalName", names[i]);
            }
            metadata.put("schemaString", schema.toString());
            String column = mapped ? "physical_number" : "number";
            crc.putArray("domainMetadata").addObject().put("domain", "delta.clustering")
                .put("configuration", "{\"clusteringColumns\":[[\"" + column + "\"]]}")
                .put("removed", false);
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var expected = snapshot.clusteringColumns();
            assertEquals(List.of("number"), expected.orElseThrow().get(0).logicalName());
            assertTrue(snapshot.externalize());
            engine.close();
            assertEquals(expected, snapshot.clusteringColumns());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retainedTimestampMatchesNativeEnablement(boolean enabled) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            var protocol = (ObjectNode) crc.get("protocol");
            protocol.put("minWriterVersion", 7).putArray("writerFeatures").add("inCommitTimestamp");
            ((ObjectNode) crc.get("metadata").get("configuration"))
                .put("delta.enableInCommitTimestamps", Boolean.toString(enabled));
            crc.put("inCommitTimestampOpt", 12345L);
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            long timestamp = snapshot.timestamp();
            if (enabled) assertEquals(12345L, timestamp);
            assertTrue(snapshot.externalize());
            engine.close();
            assertEquals(timestamp, snapshot.timestamp());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"long", "variant", "array"})
    void retainedClusteringPreservesNativeTypesAndFailures(String type) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            var protocol = (ObjectNode) crc.get("protocol");
            protocol.put("minReaderVersion", 3).put("minWriterVersion", 7);
            protocol.putArray("readerFeatures");
            protocol.putArray("writerFeatures").add("clustering").add("domainMetadata");
            if (type.equals("variant")) {
                protocol.withArray("readerFeatures").add("variantType");
                protocol.withArray("writerFeatures").add("variantType");
            }
            var schema = (ObjectNode) assertDoesNotThrow(() -> JSON.readTree(
                crc.get("metadata").get("schemaString").asText()));
            var number = (ObjectNode) schema.get("fields").get(1);
            if (type.equals("array")) {
                number.putObject("type").put("type", "array").put("elementType", "long")
                    .put("containsNull", true);
            } else number.put("type", type);
            ((ObjectNode) crc.get("metadata")).put("schemaString", schema.toString());
            crc.putArray("domainMetadata").addObject().put("domain", "delta.clustering")
                .put("configuration", "{\"clusteringColumns\":[[\"number\"]]}")
                .put("removed", false);
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            if (type.equals("long")) {
                var expected = snapshot.clusteringColumns();
                assertTrue(expected.isPresent());
                assertTrue(snapshot.externalize());
                engine.close();
                assertEquals(expected, snapshot.clusteringColumns());
            } else {
                var error = assertThrows(UnsupportedOperationException.class,
                    snapshot::clusteringColumns);
                assertTrue(snapshot.externalize());
                var retained = assertThrows(UnsupportedOperationException.class,
                    snapshot::clusteringColumns);
                assertEquals(error.getMessage(), retained.getMessage());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"string", "long", "integer", "short", "byte", "float", "double",
        "boolean", "binary", "date", "timestamp", "timestamp_ntz", "decimal(18,3)", "variant",
        "void", "interval year to month", "interval hour to second",
        "geometry(EPSG:4326)", "geometry( EPSG:4326 )",
        "geography(EPSG:4326, spherical)", "geography(EPSG:4326, SPHERICAL)"})
    void retainedSchemaMatchesNativeWalk(String type) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            String feature = type.equals("variant") ? "variantType"
                : type.equals("timestamp_ntz") ? "timestampNtz"
                : type.startsWith("geo") ? "geospatial" : null;
            if (feature != null) {
                var protocol = (ObjectNode) crc.get("protocol");
                protocol.put("minReaderVersion", 3).put("minWriterVersion", 7);
                protocol.putArray("readerFeatures").add(feature);
                protocol.putArray("writerFeatures").add(feature);
            }
            var schema = JSON.createObjectNode().put("type", "struct");
            var fields = schema.putArray("fields");
            var field = fields.addObject().put("name", "nested").put("nullable", false);
            field.putObject("metadata");
            var struct = field.putObject("type").put("type", "struct");
            var child = struct.putArray("fields").addObject().put("name", "value")
                .put("nullable", true);
            child.putObject("type").put("type", "map").put("keyType", "string")
                .put("valueContainsNull", false).putObject("valueType").put("type", "array")
                .put("containsNull", true).put("elementType", type);
            child.putObject("metadata").put("comment", "retained").put("id", 17L)
                .putObject("nested").put("enabled", true).putArray("versions").add(1L).add(2L);
            ((ObjectNode) crc.get("metadata")).put("schemaString", schema.toString());
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var expected = snapshot.schema();
            assertTrue(snapshot.externalize());
            Object hint = field(snapshot, "externalizedState");
            engine.close();
            assertEquals(expected, snapshot.schema());
            assertEquals(expected, snapshot.schema());
            assertSame(hint, field(snapshot, "externalizedState"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void completeRetainedDomainsMatchNativeWithoutLoadingEngine(boolean populated)
            throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            var domains = crc.putArray("domainMetadata");
            if (populated) {
                domains.addObject().put("domain", "user.domain").put("configuration", "{}")
                    .put("removed", false);
                domains.addObject().put("domain", "delta.rowTracking")
                    .put("configuration", "{\"rowIdHighWaterMark\":5}").put("removed", false);
            }
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var expected = snapshot.domainMetadata();
            var domain = snapshot.domainMetadata("user.domain");
            assertTrue(snapshot.externalize());
            engine.close();
            assertEquals(expected, snapshot.domainMetadata());
            assertEquals(domain, snapshot.domainMetadata("user.domain"));
            assertEquals(Optional.empty(), snapshot.domainMetadata("missing"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"interval 10000000 nanoseconds", "interval 10000 microseconds",
        "interval +10 millisecond", "interval 1 seconds ignored", " interval\t1 minute ",
        "interval 1 hour", "interval 1 day", "interval 1 weeks"})
    void acceptedRetentionFormsMatchNativeForExpiredAndFreshTransactions(String retention)
            throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            ((ObjectNode) crc.get("metadata").get("configuration"))
                .put("delta.setTransactionRetentionDuration", retention);
            var transactions = crc.putArray("setTransactions");
            transactions.addObject().put("appId", "old").put("version", 7).put("lastUpdated", 0);
            transactions.addObject().put("appId", "fresh").put("version", 8)
                .put("lastUpdated", Long.MAX_VALUE);
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var old = snapshot.transactionVersion("old");
            var fresh = snapshot.transactionVersion("fresh");
            assertEquals(Optional.empty(), old);
            assertEquals(Optional.of(8L), fresh);
            assertTrue(snapshot.externalize());
            // Retention remains native so expiration is evaluated on every read.
            assertEquals(old, snapshot.transactionVersion("old"));
            assertEquals(fresh, snapshot.transactionVersion("fresh"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retainedMetadataAnswersWithoutReconstruction(boolean includeEntries) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            var domains = crc.putArray("domainMetadata");
            var transactions = crc.putArray("setTransactions");
            if (includeEntries) {
                domains.addObject().put("domain", "delta.rowTracking")
                    .put("configuration", "{\"rowIdHighWaterMark\":-1}").put("removed", false);
                transactions.addObject().put("appId", "app").put("version", 42);
            }
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var watermark = snapshot.rowTrackingHighWaterMark();
            var transaction = snapshot.transactionVersion("app");
            assertEquals(includeEntries ? OptionalLong.of(-1) : OptionalLong.empty(), watermark);
            assertEquals(includeEntries ? Optional.of(42L) : Optional.empty(), transaction);
            assertTrue(snapshot.externalize());
            Object hint = field(snapshot, "externalizedState");
            engine.close();
            assertEquals(watermark, snapshot.rowTrackingHighWaterMark());
            assertEquals(transaction, snapshot.transactionVersion("app"));
            assertEquals(Optional.empty(), snapshot.transactionVersion("missing"));
            assertNull(field(snapshot, "snapshotHandle"));
            assertSame(hint, field(snapshot, "externalizedState"));
            snapshot.close();
            assertThrows(IllegalStateException.class,
                snapshot::rowTrackingHighWaterMark);
            assertThrows(IllegalStateException.class,
                () -> snapshot.transactionVersion("app"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"interval 10 milliseconds", "interval 1 month", "interval \u0661 day",
        "\u001cinterval 1 day"})
    void retainedTransactionExpirationMatchesNativeReader(String retention) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            ((ObjectNode) crc.get("metadata").get("configuration"))
                .put("delta.setTransactionRetentionDuration", retention);
            crc.putArray("setTransactions").addObject()
                .put("appId", "app").put("version", 42).put("lastUpdated", 0);
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var expected = snapshot.transactionVersion("app");
            assertEquals(retention.equals("interval 10 milliseconds")
                ? Optional.empty() : Optional.of(42L), expected);
            assertTrue(snapshot.externalize());
            assertEquals(expected, snapshot.transactionVersion("app"));
            if (retention.equals("interval 10 milliseconds")) {
                assertNull(field(snapshot, "snapshotHandle"));
            }
        }
    }

    @Test
    void malformedRetainedDomainPreservesNativeError() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        editLatestCrc(crc -> {
            crc.putArray("domainMetadata").addObject().put("domain", "delta.rowTracking")
                .put("configuration", "{}").put("removed", false);
        });
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var expected = assertThrows(RustKernelException.class,
                snapshot::rowTrackingHighWaterMark);
            assertTrue(snapshot.externalize());
            var actual = assertThrows(RustKernelException.class,
                snapshot::rowTrackingHighWaterMark);
            assertEquals(expected.etype(), actual.etype());
            assertEquals(expected.getMessage(), actual.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void partialMissReconstructsInsideGetter(boolean watermark) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Path commit = tempDir.resolve("table/_delta_log/00000000000000000001.json");
        Files.writeString(commit, Files.readString(commit)
            + "{\"txn\":{\"appId\":\"app\",\"version\":42}}\n"
            + "{\"domainMetadata\":{\"domain\":\"delta.rowTracking\","
            + "\"configuration\":\"{\\\"rowIdHighWaterMark\\\":99}\",\"removed\":false}}\n");
        try (Engine backing = Engine.defaultEngine(Map.of())) {
            var engine = new FailingMaterializationEngine((EngineImpl) backing);
            try (Snapshot snapshot = Snapshot.load(engine, table)) {
                assertTrue(snapshot.externalize());
                Object hint = field(snapshot, "externalizedState");
                Executable read = watermark ? snapshot::rowTrackingHighWaterMark
                    : () -> snapshot.transactionVersion("app");
                engine.failure = new IllegalArgumentException("materialization failed");
                assertSame(engine.failure,
                    assertThrows(IllegalArgumentException.class, read));
                assertSame(hint, field(snapshot, "externalizedState"));
                assertNull(field(snapshot, "snapshotHandle"));
                engine.failure = null;
                if (watermark) {
                    assertEquals(99L, snapshot.rowTrackingHighWaterMark().orElseThrow());
                } else {
                    assertEquals(Optional.of(42L), snapshot.transactionVersion("app"));
                }
                assertNull(field(snapshot, "snapshotHandle"));
                assertSame(hint, field(snapshot, "externalizedState"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void internalizeCallbackProtectsBuilderAcquisition(boolean externalizeFirst) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var schema = snapshot.schema();
            if (externalizeFirst) assertTrue(snapshot.externalize());
            try (ScanBuilder builder = snapshot.internalize(resident -> {
                assertSame(snapshot, resident);
                // Attempt before acquiring a child owner, so only the callback protects residency.
                assertFalse(CompletableFuture.supplyAsync(resident::externalize)
                    .orTimeout(5, TimeUnit.SECONDS).join());
                assertFalse(resident.externalize());
                return resident.scanBuilder();
            })) {
                Object owner = field(snapshot, "snapshotHandle");
                // The builder retains its own native Snapshot after the callback.
                assertTrue(snapshot.externalize());
                assertNull(field(snapshot, "snapshotHandle"));
                try (Scan scan = builder.build()) {
                    assertEquals(schema, scan.logicalSchema());
                }
                assertEquals(schema, snapshot.internalize(Snapshot::schema));
                assertNotSame(owner, field(snapshot, "snapshotHandle"));
            }
            assertTrue(snapshot.externalize());
        }
    }

    @Test
    void callbackFailureLeavesResidentSnapshotAndReleasesLock() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            var failure = new IllegalArgumentException("operation failed");
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> snapshot.internalize(resident -> { throw failure; })));
            assertNotNull(field(snapshot, "snapshotHandle"));
            assertNull(field(snapshot, "externalizedState"));
            assertEquals(3, snapshot.schema().fields().size());
            assertTrue(CompletableFuture.supplyAsync(snapshot::externalize)
                .get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void rejectsInvalidCallbackCallsBeforeInvokingOperation() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            Object hint = field(snapshot, "externalizedState");
            assertThrows(NullPointerException.class, () -> snapshot.internalize(null));
            assertSame(hint, field(snapshot, "externalizedState"));
            assertNull(field(snapshot, "snapshotHandle"));
            snapshot.close();
            assertThrows(IllegalStateException.class,
                () -> snapshot.internalize(resident -> fail("closed callback must not run")));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitInternalizationRetainsHandleUntilNextExternalize(boolean useScan)
            throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var schema = snapshot.schema();
            var metadata = snapshot.metadata();
            for (int cycle = 0; cycle < 3; cycle++) {
                assertTrue(snapshot.externalize());
                Object state = field(snapshot, "externalizedState");
                SnapshotHint hint = snapshot.toSnapshotHint();
                assertNotNull(state);
                assertNull(field(snapshot, "snapshotHandle"));
                assertSame(hint.getMetadata(), snapshot.metadata());
                assertSame(hint.getProtocol(), snapshot.protocol());
                snapshot.tableRoot();
                snapshot.fileStats();
                snapshot.fileSizeHistogram();
                snapshot.externalize();
                assertSame(state, field(snapshot, "externalizedState"));
                assertNull(field(snapshot, "snapshotHandle"));

                snapshot.internalize();
                if (useScan) {
                    try (ScanBuilder builder = snapshot.scanBuilder();
                         Scan scan = builder.build();
                         Snapshot scanSnapshot = scan.snapshot()) {
                        assertEquals(schema, scan.logicalSchema());
                        assertEquals(metadata, scanSnapshot.metadata());
                    }
                } else {
                    assertEquals(schema, snapshot.schema());
                }
                Object owner = field(snapshot, "snapshotHandle");
                assertNotNull(owner);
                assertNull(field(snapshot, "externalizedState"));
                assertEquals(schema, snapshot.schema());
                assertEquals(metadata, snapshot.metadata());
                snapshot.timestamp();
                assertSame(owner, field(snapshot, "snapshotHandle"));
            }
            snapshot.close();
            assertNull(field(snapshot, "snapshotHandle"));
            assertNull(field(snapshot, "externalizedState"));
        }
    }

    @Test
    void hintAccessorsRemainAvailableUntilExplicitInternalization() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var schema = snapshot.schema();
            var metadata = snapshot.metadata();
            var protocol = snapshot.protocol();
            var stats = snapshot.fileStats();
            long timestamp = snapshot.timestamp();
            var hint = snapshot.toSnapshotHint();
            snapshot.externalize();
            snapshot.externalize();
            assertFalse(snapshot.isClosed());
            assertEquals(metadata, snapshot.metadata());
            assertEquals(protocol, snapshot.protocol());
            assertEquals(stats, snapshot.fileStats());
            assertEquals(schema, snapshot.schema());
            assertEquals(timestamp, snapshot.timestamp());
            assertNull(field(snapshot, "snapshotHandle"));
            var externalizedState = snapshot.toSnapshotHint();
            assertEquals(hint.getMetadata(), externalizedState.getMetadata());
            assertEquals(hint.getLogFiles(), externalizedState.getLogFiles());
            assertEquals(
                hint.getPublicationWatermark(), externalizedState.getPublicationWatermark());
            assertEquals(hint.getCrc().orElseThrow().getAllFiles(),
                externalizedState.getCrc().orElseThrow().getAllFiles());
            snapshot.internalize();
            assertEquals(schema, snapshot.schema());
            // The reconstructed snapshot can be used from another thread.
            assertEquals(timestamp,
                CompletableFuture.supplyAsync(snapshot::timestamp).get().longValue());
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                snapshot.close();
                Scan scan = builder.build();
                try (scan; Snapshot scanSnapshot = scan.snapshot()) {
                    assertEquals(schema, scan.logicalSchema());
                    assertEquals(metadata, scanSnapshot.metadata());
                    assertEquals(protocol, scanSnapshot.protocol());
                }
                assertThrows(IllegalStateException.class, scan::snapshot);
            }
            assertThrows(IllegalStateException.class, snapshot::externalize);
        }
    }

    @Test
    void transactionBuilderOwnsReconstructedSnapshot() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            snapshot.externalize();
            snapshot.internalize();
            try (var builder = snapshot.transactionBuilder(engine, "handoff-test", "WRITE", true)) {
                assertTrue(snapshot.externalize());
                snapshot.close();
                builder.withTransactionId("handoff-app", 3);
                try (Transaction transaction = builder.build()) {
                    assertEquals(2, transaction.commit());
                }
            }
            try (Snapshot committed = Snapshot.load(engine, table)) {
                assertEquals(Optional.of(3L), committed.transactionVersion("handoff-app"));
            }
        }
    }

    @Test
    void reconstructionUsesCapturedVersionAfterNewCommits() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            snapshot.externalize();
            Path log = tempDir.resolve("table/_delta_log");
            Files.copy(log.resolve("00000000000000000001.json"),
                log.resolve("00000000000000000002.json"));
            snapshot.internalize();
            assertEquals(1, ((SnapshotImpl) snapshot).withHandle(
                FfiRuntime.lib()::version).longValue());
            try (Snapshot latest = Snapshot.load(engine, table)) {
                assertEquals(2, latest.version());
            }
        }
    }

    @Test
    void reconstructionDoesNotNeedToReadTheLog() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            snapshot.externalize();
            Files.move(tempDir.resolve("table/_delta_log"), tempDir.resolve("hidden-log"));
            snapshot.internalize();
            assertEquals(1, ((SnapshotImpl) snapshot).withHandle(
                FfiRuntime.lib()::version).longValue());
            try (ScanBuilder builder = snapshot.scanBuilder(); Scan scan = builder.build()) {
                assertEquals(snapshot.schema(), scan.logicalSchema());
            }
        }
    }

    @Test
    void onlyHintBackedAccessorsRemainUsableAfterEngineClose() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            snapshot.externalize();
            var hint = snapshot.toSnapshotHint();
            String root = snapshot.tableRoot();
            var stats = snapshot.fileStats();
            var histogram = snapshot.fileSizeHistogram();
            var schema = snapshot.schema();
            var timestamp = snapshot.timestamp();
            assertSame(hint.getMetadata(), snapshot.metadata());
            engine.close();
            assertThrows(IllegalStateException.class, snapshot::internalize);
            assertFalse(snapshot.isClosed());
            assertNotNull(field(snapshot, "externalizedState"));
            SnapshotTestUtils.assertHintFieldsEqual(hint, snapshot.toSnapshotHint());
            assertNull(field(snapshot, "snapshotHandle"));
            assertSame(hint.getProtocol(), snapshot.protocol());
            assertEquals(root, snapshot.tableRoot());
            assertEquals(stats, snapshot.fileStats());
            assertEquals(histogram, snapshot.fileSizeHistogram());
            assertEquals(1, snapshot.version());
            assertSame(hint.getMetadata(), snapshot.metadata());
            assertEquals(schema, snapshot.schema());
            assertEquals(timestamp, snapshot.timestamp());
            assertThrows(IllegalStateException.class, snapshot::scanBuilder);
            SnapshotTestUtils.assertHintFieldsEqual(hint, snapshot.toSnapshotHint());
            assertNull(field(snapshot, "snapshotHandle"));
        }
    }

    @Test
    void absentCrcStatsStayAbsentAfterHandoff() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Files.delete(tempDir.resolve("table/_delta_log/00000000000000000001.crc"));
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.fileStats().isEmpty());
            snapshot.externalize();
            assertTrue(snapshot.toSnapshotHint().getCrc().isEmpty());
            engine.close();
            assertTrue(snapshot.fileStats().isEmpty());
            assertTrue(snapshot.fileSizeHistogram().isEmpty());
        }
    }

    private static void readAccessors(Snapshot snapshot) {
        snapshot.tableRoot();
        snapshot.schema();
        snapshot.metadata();
        snapshot.protocol();
        snapshot.fileStats();
        snapshot.fileSizeHistogram();
        snapshot.domainMetadata();
        snapshot.clusteringColumns();
    }

    @Test
    void staleCrcStatsMatchNativeBeforeAnyInternalizingAccessor() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Path log = tempDir.resolve("table/_delta_log");
        ObjectMapper mapper = new ObjectMapper();
        Path latest = log.resolve("00000000000000000001.crc");
        ObjectNode crc = (ObjectNode) mapper.readTree(Files.readString(latest));
        crc.put("numFiles", 1).put("tableSizeBytes", 1);
        crc.withArray("allFiles").remove(1);
        Files.writeString(log.resolve("00000000000000000000.crc"), crc.toString());
        Files.delete(latest);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertEquals(1, snapshot.version());
            // The only on-disk CRC is stale and must not become retained hint statistics.
            assertTrue(snapshot.toSnapshotHint().getCrc().isEmpty());
            assertIdleStatsMatchNative(snapshot);
        }
    }

    private static void assertIdleStatsMatchNative(Snapshot snapshot) throws Exception {
        var stats = snapshot.fileStats();
        var histogram = snapshot.fileSizeHistogram();
        snapshot.externalize();
        assertEquals(stats, snapshot.fileStats());
        assertEquals(histogram, snapshot.fileSizeHistogram());
        assertNull(field(snapshot, "snapshotHandle"));
        assertNotNull(field(snapshot, "externalizedState"));
    }

    @Test
    void richMetadataMatchesNativeWhileTheHintRemainsIdle() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        ObjectMapper mapper = new ObjectMapper();
        Path log = tempDir.resolve("table/_delta_log");
        Path crcPath = log.resolve("00000000000000000001.crc");
        ObjectNode crc = (ObjectNode) mapper.readTree(Files.readString(crcPath));
        ObjectNode metadata = (ObjectNode) crc.get("metadata");
        metadata.put("name", "").put("description", "table description").put("createdTime", 12345);
        ((ObjectNode) metadata.get("format").get("options")).put("customOption", "");
        ((ObjectNode) metadata.get("configuration")).put("custom.property", "value");
        metadata.withArray("partitionColumns").add("letter");
        Files.writeString(crcPath, crc.toString());
        Path commit = log.resolve("00000000000000000000.json");
        var actions = Files.readAllLines(commit);
        actions.set(0, mapper.createObjectNode().set("metaData", metadata).toString());
        Files.write(commit, actions);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var expected = snapshot.metadata();
            assertEquals(Optional.of(""), expected.name());
            assertEquals(Optional.of("table description"), expected.description());
            assertEquals(Optional.of(12345L), expected.createdTime());
            assertEquals(Map.of("customOption", ""), expected.formatOptions());
            snapshot.externalize();
            assertEquals(expected, snapshot.metadata());
            assertEquals(java.util.List.of("letter"), snapshot.metadata().partitionColumns());
            assertNull(field(snapshot, "snapshotHandle"));
            engine.close();
            assertEquals(expected, snapshot.metadata());
        }
    }

    private static Object field(Snapshot snapshot, String name) throws Exception {
        var field = SnapshotImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(snapshot);
    }

    @Test
    void emptyTransactionIdSurvivesNativeReconstruction() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Path crcPath = tempDir.resolve("table/_delta_log/00000000000000000001.crc");
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode crc = (ObjectNode) mapper.readTree(Files.readString(crcPath));
        crc.putArray("setTransactions").addObject().put("appId", "").put("version", 9);
        Files.writeString(crcPath, mapper.writeValueAsString(crc));
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertEquals(Optional.of(9L), snapshot.transactionVersion(""));
            snapshot.externalize();
            snapshot.internalize();
            assertEquals(Optional.of(9L), snapshot.transactionVersion(""));
        }
    }

    @Test
    void emptyCrcAddPathSurvivesNativeReconstruction() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Path crcPath = tempDir.resolve("table/_delta_log/00000000000000000001.crc");
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode crc = (ObjectNode) mapper.readTree(Files.readString(crcPath));
        ((ObjectNode) crc.get("allFiles").get(0)).put("path", "");
        Files.writeString(crcPath, mapper.writeValueAsString(crc));
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var schema = snapshot.schema();
            assertEquals("", snapshot.toSnapshotHint().getCrc().orElseThrow()
                .getAllFiles().orElseThrow().get(0).path());
            snapshot.externalize();
            assertFalse(snapshot.isClosed());
            assertEquals("", snapshot.toSnapshotHint().getCrc().orElseThrow()
                .getAllFiles().orElseThrow().get(0).path());
            snapshot.internalize();
            assertEquals(schema, snapshot.schema());
            try (ScanBuilder builder = snapshot.scanBuilder(); Scan scan = builder.build()) {
                assertEquals(schema, scan.logicalSchema());
            }
        }
    }

    @Test
    void failedExportPreservesNativeOwner() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var schema = snapshot.schema();
            var owner = field(snapshot, "snapshotHandle");
            engine.close();
            assertThrows(IllegalStateException.class, snapshot::externalize);
            snapshot.internalize();
            assertFalse(snapshot.isClosed());
            assertEquals(schema, snapshot.schema());
            assertSame(owner, field(snapshot, "snapshotHandle"));
            assertEquals(1, snapshot.version());
            assertEquals(3, snapshot.schema().fields().size());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeDefersNativeReleaseUntilTheBorrowReturns(boolean externalized) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            SnapshotReader reader = snapshot.reader().withCorrelationId("close");
            if (externalized) assertTrue(snapshot.externalize());
            ((SnapshotImpl) snapshot).withHandle(handle -> {
                snapshot.close();
                assertTrue(snapshot.isClosed());
                assertEquals(1, FfiRuntime.lib().version(handle));
                return null;
            });
            assertNull(field(snapshot, "externalizedState"));
            assertNull(field(snapshot, "snapshotHandle"));
            assertThrows(IllegalStateException.class, snapshot::schema);
            assertThrows(IllegalStateException.class, reader::timestamp);
        }
    }

    @Test
    void externalizingDuringBorrowReturnsFalseWithoutChangingResidency() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            ((SnapshotImpl) snapshot).withHandle(handle -> {
                assertFalse(snapshot.externalize());
                assertEquals(1, FfiRuntime.lib().version(handle));
                return null;
            });
            assertNotNull(field(snapshot, "snapshotHandle"));
            assertNull(field(snapshot, "externalizedState"));
            snapshot.timestamp();
            assertTrue(snapshot.externalize());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void hintConversionPreservesResidency(boolean externalize) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            if (externalize) snapshot.externalize();
            Object owner = field(snapshot, "snapshotHandle");
            Object state = field(snapshot, "externalizedState");
            SnapshotHint converted = snapshot.toSnapshotHint();
            assertEquals(snapshot.version(), converted.getVersion());
            assertEquals(snapshot.metadata(), converted.getMetadata());
            assertSame(owner, field(snapshot, "snapshotHandle"));
            assertSame(state, field(snapshot, "externalizedState"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void externalizeDoesNotWaitForAnotherThreadUsingTheSnapshot(boolean externalized)
            throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            if (externalized) assertTrue(snapshot.externalize());
            Object hint = field(snapshot, "externalizedState");
            CountDownLatch borrowed = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            var operation = CompletableFuture.runAsync(() ->
                ((SnapshotImpl) snapshot).withHandle(handle -> {
                    borrowed.countDown();
                    try {
                        assertTrue(release.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                    assertEquals(1, FfiRuntime.lib().version(handle));
                    return null;
                }));
            try {
                assertTrue(borrowed.await(5, TimeUnit.SECONDS));
                assertFalse(CompletableFuture.supplyAsync(snapshot::externalize)
                    .get(5, TimeUnit.SECONDS));
            } finally {
                release.countDown();
                operation.get(5, TimeUnit.SECONDS);
            }
            assertEquals(externalized, field(snapshot, "snapshotHandle") == null);
            assertSame(hint, field(snapshot, "externalizedState"));
            assertTrue(snapshot.externalize());
        }
    }

    @Test
    void nativeBuilderSurvivesExternalization() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            var schema = snapshot.schema();
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                assertTrue(snapshot.externalize());
                assertNull(field(snapshot, "snapshotHandle"));
                assertNotNull(field(snapshot, "externalizedState"));
                try (Scan scan = builder.build(); Snapshot second = scan.snapshot()) {
                    assertEquals(schema, scan.logicalSchema());
                    assertEquals(schema, second.schema());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nativeScanAndSnapshotSurviveExternalization(boolean closeScan) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table);
             ScanBuilder builder = snapshot.scanBuilder();
             Scan scan = builder.build();
             Snapshot second = scan.snapshot()) {
            var schema = snapshot.schema();
            if (closeScan) scan.close();
            assertTrue(snapshot.externalize());
            assertNull(field(snapshot, "snapshotHandle"));
            assertNotNull(field(snapshot, "externalizedState"));
            if (!closeScan) assertEquals(schema, scan.logicalSchema());
            assertEquals(schema, second.schema());
            snapshot.internalize();
            assertEquals(schema, snapshot.schema());
            assertTrue(snapshot.externalize());
            snapshot.close();
            assertEquals(schema, second.schema());
        }
    }

    @Test
    void nativeOperationsRestoreExternalizedState() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            Snapshot alias = snapshot;
            snapshot.internalize();
            Object resident = field(snapshot, "snapshotHandle");
            snapshot.internalize();
            assertSame(resident, field(snapshot, "snapshotHandle"));
            assertTrue(snapshot.externalize());
            assertTrue(alias.externalize());
            Object hint = field(snapshot, "externalizedState");
            for (Executable operation : List.<Executable>of(
                    alias::schema,
                    alias::timestamp, alias::logSegment, alias::logSegmentStats,
                    alias::domainMetadata,
                    alias::clusteringColumns,
                    () -> alias.domainMetadata("app"),
                    () -> {
                        try (var builder = alias.scanBuilder(); var scan = builder.build()) {
                            assertEquals(3, scan.logicalSchema().fields().size());
                        }
                    },
                    () -> {
                        try (var builder = alias.transactionBuilder(
                                engine, "test", "WRITE", true)) {
                            assertNotNull(builder);
                        }
                    })) {
                assertDoesNotThrow(operation);
                assertNull(field(snapshot, "snapshotHandle"));
                assertSame(hint, field(snapshot, "externalizedState"));
            }
            alias.internalize();
            assertEquals(3, alias.schema().fields().size());
            assertNull(field(snapshot, "externalizedState"));
            snapshot.close();
            assertThrows(IllegalStateException.class, alias::internalize);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedReconstructionPreservesHintForRetry(boolean useCallback) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine backing = Engine.defaultEngine(Map.of())) {
            FailingMaterializationEngine engine =
                new FailingMaterializationEngine((EngineImpl) backing);
            try (Snapshot snapshot = Snapshot.load(engine, table)) {
                long timestamp = snapshot.timestamp();
                snapshot.externalize();
                Object hint = field(snapshot, "externalizedState");
                SnapshotReader reader = snapshot.reader().withCorrelationId("retry");
                engine.failure = new IllegalArgumentException("materialization failed");
                assertSame(engine.failure,
                    assertThrows(IllegalArgumentException.class, reader::checkpointInfo));
                assertSame(hint, field(snapshot, "externalizedState"));
                assertNull(field(snapshot, "snapshotHandle"));
                Executable reconstruct = useCallback
                    ? () -> snapshot.internalize(resident -> fail("failed reconstruction callback"))
                    : snapshot::internalize;
                assertSame(engine.failure,
                    assertThrows(IllegalArgumentException.class, reconstruct));
                assertFalse(snapshot.isClosed());
                assertSame(hint, field(snapshot, "externalizedState"));
                assertNull(field(snapshot, "snapshotHandle"));
                engine.failure = null;
                assertTrue(reader.checkpointInfo().isEmpty());
                assertSame(hint, field(snapshot, "externalizedState"));
                assertNull(field(snapshot, "snapshotHandle"));
                if (useCallback) {
                    assertEquals(timestamp, snapshot.internalize(Snapshot::timestamp).longValue());
                } else {
                    snapshot.internalize();
                }
                assertEquals(timestamp, snapshot.timestamp());
                assertNotNull(field(snapshot, "snapshotHandle"));
                assertNull(field(snapshot, "externalizedState"));
            }
        }
    }

    @Test
    void temporaryNativeAccessRestoresHintAfterFailureAndNestedAccess() throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertTrue(snapshot.externalize());
            Object hint = field(snapshot, "externalizedState");
            var failure = new IllegalArgumentException("operation failed");
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> ((SnapshotImpl) snapshot).withHandle(handle -> {
                    assertEquals(3, snapshot.schema().fields().size());
                    snapshot.internalize();
                    ((SnapshotImpl) snapshot).withHandle(nested -> {
                        assertSame(handle, nested);
                        return null;
                    });
                    assertFalse(snapshot.externalize());
                    throw failure;
                })));
            assertNull(field(snapshot, "snapshotHandle"));
            assertSame(hint, field(snapshot, "externalizedState"));
            assertEquals(3, snapshot.schema().fields().size());
            assertNull(field(snapshot, "snapshotHandle"));
        }
    }

    private static final class FailingMaterializationEngine implements EngineImpl {
        private final EngineImpl delegate;
        private RuntimeException failure;

        private FailingMaterializationEngine(EngineImpl delegate) { this.delegate = delegate; }
        @Override public <R> R withMaterializedHandle(String root, Function<Pointer, R> call) {
            if (failure != null) throw failure;
            return delegate.withMaterializedHandle(root, call);
        }
        @Override public <R> R withHandle(Function<Pointer, R> call) {
            return delegate.withHandle(call);
        }
        @Override public Optional<RustException> lastEngineError(String operation) {
            return delegate.lastEngineError(operation);
        }
        @Override public boolean isClosed() { return delegate.isClosed(); }
        @Override public void close() { delegate.close(); }
    }
}
