package delta.io.unified;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import delta.io.unified.commit.Committer;
import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

class CatalogCommitterTest {
    private static final String TABLE_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(longs = {1, 2})
    void snapshotLoadsMixedPublishedAndStagedCatalogTail(long targetVersion) throws Exception {
        // GIVEN: the catalog returns published version 1 and staged version 2 in one log tail.
        FileMeta original = writeCatalogManagedV1StagedTable(directory);
        Path originalPath = Path.of(URI.create(original.location()));
        Path logDir = directory.resolve("_delta_log");
        Path publishedPath = logDir.resolve("00000000000000000001.json");
        Files.move(originalPath, publishedPath);
        FileMeta published = new FileMeta(publishedPath.toUri().toString(),
            Files.getLastModifiedTime(publishedPath).toMillis(), Files.size(publishedPath));
        Path stagedPath = logDir.resolve("_staged_commits")
            .resolve(String.format("%020d.%s.json", 2L, UUID.randomUUID()));
        Files.writeString(stagedPath,
            Files.readString(publishedPath, StandardCharsets.UTF_8)
                .replace("1612345679", "1612345680"),
            StandardCharsets.UTF_8);
        FileMeta staged = new FileMeta(stagedPath.toUri().toString(),
            Files.getLastModifiedTime(stagedPath).toMillis(), Files.size(stagedPath));

        // WHEN: the bundled native kernel builds the latest or a time-travel snapshot.
        try (Engine engine = Engine.defaultEngine(Map.of());
                SnapshotBuilder builder = SnapshotBuilder.forTable(
                    engine, directory.toUri().toString())) {
            builder.withMaxCatalogVersion(2).withLogTail(List.of(published, staged));
            if (targetVersion == 1) builder.atVersion(targetVersion);
            try (Snapshot snapshot = builder.build()) {
                // THEN: replay uses the original paths and reads the selected commit's timestamp.
                assertEquals(targetVersion, snapshot.version());
                assertEquals(1612345678L + targetVersion, snapshot.timestamp());
                assertEquals(List.of("id"),
                    snapshot.schema().fields().stream().map(StructField::name).toList());
                List<FileMeta> commits = snapshot.logSegment().commitFiles();
                assertEquals(targetVersion + 1, commits.size());
                assertEquals(published, commits.get(1));
                if (targetVersion == 2) assertEquals(staged, commits.get(2));
                assertFalse(Files.exists(originalPath));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void updateConsumesCommitterAndContainsCallbackFailures(int mode) throws Exception {
        FileMeta staged = writeCatalogManagedV1StagedTable(directory);
        Files.delete(Path.of(URI.create(staged.location())));
        AtomicInteger calls = new AtomicInteger();
        try (Engine engine = Engine.defaultEngine(Map.of());
                SnapshotBuilder builder = SnapshotBuilder.forTable(
                    engine, directory.toUri().toString());
                Snapshot snapshot = builder.withMaxCatalogVersion(0).build();
                UpdateTableTransactionBuilder transactionBuilder = snapshot.transactionBuilder(
                    engine, "catalog-test", "WRITE", true);
                Committer committer = Committer.unityCatalog(TABLE_ID, "cat", "sch", "tbl", r -> {
                    calls.incrementAndGet();
                    assertEquals(TABLE_ID, r.tableId());
                    assertEquals(1, r.stagedCommit().orElseThrow().version());
                    if (mode == 1) throw new IllegalStateException("callback failure");
                    return mode == 2 ? "catalog rejection" : null;
                });
                Transaction transaction = transactionBuilder.buildWithCommitter(committer)) {
            committer.close();
            if (mode == 0) {
                try (CommittedTransaction result = transaction.commitWithResult()) {
                    assertEquals(1, result.version());
                    try (Snapshot committed = result.getPostCommitSnapshot().orElseThrow()) {
                        assertEquals(1, committed.version());
                    }
                }
            } else {
                RustKernelException error = assertThrows(
                    RustKernelException.class, transaction::commitWithResult);
                assertTrue(error.getMessage().contains(
                    mode == 1 ? "callback failure" : "catalog rejection"));
            }
            assertEquals(1, calls.get());
            try (UpdateTableTransactionBuilder another = snapshot.transactionBuilder(
                    engine, "catalog-test", "WRITE", true)) {
                assertThrows(IllegalStateException.class, () -> another.buildWithCommitter(committer));
            }
        }
    }

    @Test
    void publicationReturnsIndependentSnapshotAndConsumesCommitter() throws Exception {
        FileMeta staged = writeCatalogManagedV1StagedTable(directory);
        AtomicInteger calls = new AtomicInteger();
        try (Engine engine = Engine.defaultEngine(Map.of());
                SnapshotBuilder builder = SnapshotBuilder.forTable(
                    engine, directory.toUri().toString());
                Snapshot snapshot = builder.withMaxCatalogVersion(1)
                    .withLogTail(List.of(staged)).build();
                Committer committer = Committer.unityCatalog(TABLE_ID, "cat", "sch", "tbl", r -> {
                    calls.incrementAndGet();
                    return null;
                });
                Snapshot published = snapshot.publish(committer)) {
            assertNotSame(snapshot, published);
            snapshot.close();
            assertEquals(1, published.version());
            assertTrue(Files.exists(directory.resolve("_delta_log/00000000000000000001.json")));
            assertThrows(IllegalStateException.class, () -> published.publish(committer));
            assertEquals(1, published.logSegment().maxPublishedVersion().orElseThrow());
            assertEquals(0, calls.get());
        }
    }

    @Test
    void publicationFailureConsumesCommitterAndPreservesSnapshot() throws Exception {
        FileMeta staged = writeCatalogManagedV1StagedTable(directory);
        try (Engine engine = Engine.defaultEngine(Map.of());
                SnapshotBuilder builder = SnapshotBuilder.forTable(
                    engine, directory.toUri().toString());
                Snapshot snapshot = builder.withMaxCatalogVersion(1)
                    .withLogTail(List.of(staged)).build();
                Committer committer = Committer.unityCatalog(
                    TABLE_ID, "cat", "sch", "tbl", r -> null)) {
            Files.delete(Path.of(URI.create(staged.location())));
            assertThrows(RustKernelException.class, () -> snapshot.publish(committer));
            assertEquals(1, snapshot.version());
            assertThrows(IllegalStateException.class, () -> snapshot.publish(committer));
        }
    }

    @Test
    void createAcceptsTypedCommitterAndAbandonedCommittersDoNotCallBack() {
        AtomicInteger calls = new AtomicInteger();
        var schema = new StructType(List.of(
            new StructField("id", DataType.Primitive.LONG, true, Map.of())));
        try (Committer abandoned = Committer.unityCatalog(TABLE_ID, "cat", "sch", "tbl", r -> {
            calls.incrementAndGet();
            return null;
        })) { }
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = CreateTableTransactionBuilder.create(
                    engine, directory.toUri().toString(), schema, "catalog-test", true);
                Committer committer = Committer.unityCatalog(TABLE_ID, "cat", "sch", "tbl", r -> {
                    calls.incrementAndGet();
                    return null;
                });
                CreateTableTransaction transaction = builder.buildWithCommitter(committer)) {
            assertNotNull(transaction);
            try (CreateTableTransactionBuilder other = CreateTableTransactionBuilder.create(
                    engine, directory.resolve("other").toUri().toString(), schema,
                    "catalog-test", true)) {
                assertThrows(IllegalStateException.class, () -> other.buildWithCommitter(committer));
            }
        }
        assertEquals(0, calls.get());
    }

    private static FileMeta writeCatalogManagedV1StagedTable(Path tableDir)
            throws IOException {
        Path logDir = tableDir.resolve("_delta_log");
        Files.createDirectories(logDir);

        String schemaJson =
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}]}";
        String schemaStringEscaped = schemaJson.replace("\"", "\\\"");
        String commitInfo =
            "{\"commitInfo\":{\"timestamp\":1612345678,\"inCommitTimestamp\":1612345678,"
                + "\"operation\":\"CREATE TABLE\",\"operationParameters\":{},"
                + "\"isBlindAppend\":true}}";
        String protocol =
            "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,"
                + "\"readerFeatures\":[\"catalogManaged\",\"vacuumProtocolCheck\"],"
                + "\"writerFeatures\":[\"inCommitTimestamp\",\"catalogManaged\","
                + "\"vacuumProtocolCheck\"]}}";
        String metadata =
            "{\"metaData\":{\"id\":\"test_id\",\"format\":{\"provider\":\"parquet\","
                + "\"options\":{}},\"schemaString\":\"" + schemaStringEscaped + "\","
                + "\"partitionColumns\":[],\"configuration\":{"
                + "\"delta.enableInCommitTimestamps\":\"true\","
                + "\"delta.inCommitTimestampEnablementVersion\":\"0\","
                + "\"delta.inCommitTimestampEnablementTimestamp\":\"1612345678\","
                + "\"io.unitycatalog.tableId\":\"" + TABLE_ID
                + "\"},\"createdTime\":1677811175819}}";
        Files.writeString(
            logDir.resolve("00000000000000000000.json"),
            commitInfo + "\n" + protocol + "\n" + metadata + "\n",
            StandardCharsets.UTF_8);

        Path stagedDir = logDir.resolve("_staged_commits");
        Files.createDirectories(stagedDir);
        String fileName = String.format("%020d.%s.json", 1L, UUID.randomUUID());
        String commit =
            "{\"commitInfo\":{\"timestamp\":1612345679,"
                + "\"inCommitTimestamp\":1612345679,\"operation\":\"WRITE\","
                + "\"operationParameters\":{},\"isBlindAppend\":true}}\n";
        Path stagedCommit = stagedDir.resolve(fileName);
        Files.writeString(stagedCommit, commit, StandardCharsets.UTF_8);
        return new FileMeta(stagedCommit.toUri().toString(),
            Files.getLastModifiedTime(stagedCommit).toMillis(), Files.size(stagedCommit));
    }
}
