package delta.io.unified;

import delta.io.unified.engine.Engine;
import delta.io.unified.snapshot.Metadata;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class SnapshotHintAccessorsTest {
    @Test
    void exportedAccessorsRetainValuesAfterSourceCloses(@TempDir Path tempDir) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        SnapshotHint hint;
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            hint = snapshot.toSnapshotHint();
            assertEquals(snapshot.version(), hint.getVersion());
            assertEquals(snapshot.metadata(), hint.getMetadata());
            assertEquals(snapshot.protocol(), hint.getProtocol());
            assertFalse(hint.getLogFiles().isEmpty());
            assertEquals(SnapshotHintFreshness.LATEST, hint.getFreshness());
            assertEquals(PublicationWatermark.Kind.PUBLISHED_THROUGH,
                hint.getPublicationWatermark().getKind());
            assertEquals(1, snapshot.version());
            assertFalse(snapshot.isClosed());
            try (ScanBuilder builder = snapshot.scanBuilder()) {
                assertNotNull(builder);
            }
        }
        assertEquals(1, hint.getVersion());
        assertEquals("unified-kernel-test", hint.getMetadata().id());
        assertEquals(1, hint.getProtocol().minReaderVersion());
        assertEquals(1, hint.getPublicationWatermark().getVersion().orElseThrow());
        assertTrue(hint.getLastCheckpoint().isEmpty());
        assertEquals(1, hint.getCrc().orElseThrow().getVersion());
        assertEquals(2, hint.getCrc().orElseThrow().getAllFiles().orElseThrow().size());
        assertThrows(UnsupportedOperationException.class, () -> hint.getLogFiles().clear());
    }

    @ParameterizedTest
    @ValueSource(strings = {"lastManifestCommit", "backReference"})
    void metadataDoesNotRequireRepresentableHint(String field, @TempDir Path tempDir)
            throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Metadata expected;
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            expected = snapshot.metadata();
        }
        Path crc = tempDir.resolve("table/_delta_log/00000000000000000001.crc");
        String json = Files.readString(crc);
        if (field.equals("lastManifestCommit")) {
            json = "{\"lastManifestCommit\":{\"version\":1,\"contentRootVersion\":1},"
                + json.substring(1);
        } else {
            json = json.replace("\"path\":\"part-0.parquet\"",
                "\"path\":\"part-0.parquet\","
                    + "\"backReference\":{\"manifest\":\"metadata/leaf.parquet\",\"pos\":0}");
        }
        Files.writeString(crc, json);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertEquals(expected, snapshot.metadata());
            RuntimeException error = assertThrows(RuntimeException.class, snapshot::toSnapshotHint);
            assertTrue(error.getMessage().contains(field), error.getMessage());
            assertEquals(expected, snapshot.metadata());
            assertEquals(1, snapshot.version());
        }
    }

    @Test
    void emptyApplicationIdIsAValidTransactionLookup(@TempDir Path tempDir) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        Path crc = tempDir.resolve("table/_delta_log/00000000000000000001.crc");
        Path commit = tempDir.resolve("table/_delta_log/00000000000000000001.json");
        Files.writeString(commit, Files.readString(commit)
            + "{\"txn\":{\"appId\":\"\",\"version\":17}}\n");
        String json = Files.readString(crc);
        Files.writeString(crc, "{\"setTransactions\":[{\"appId\":\"\",\"version\":17}],"
            + json.substring(1));
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            assertEquals(Optional.of(17L), snapshot.transactionVersion(""));
            assertEquals(Optional.empty(), snapshot.transactionVersion("missing"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exportRequiresOpenOwners(boolean closeSnapshot, @TempDir Path tempDir) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(tempDir);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            if (closeSnapshot) snapshot.close();
            else engine.close();
            assertThrows(IllegalStateException.class, snapshot::toSnapshotHint);
        }
    }
}
