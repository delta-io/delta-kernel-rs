package delta.io.unified;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

class CommittedTransactionTest {
    @TempDir Path directory;

    private CreateTableTransactionBuilder createBuilder(Engine engine) {
        StructType schema = new StructType(List.of(
            new StructField("id", DataType.Primitive.LONG, true, Map.of())));
        CreateTableTransactionBuilder builder = CreateTableTransactionBuilder.create(
            engine, directory.toUri().toString(), schema, "commit-result-test", true);
        builder.withTableProperty("delta.feature.domainMetadata", "supported");
        return builder;
    }

    private void createTable(Engine engine) {
        try (CreateTableTransactionBuilder builder = createBuilder(engine);
                CreateTableTransaction transaction = builder.build()) {
            assertEquals(0, transaction.commit());
        }
    }

    private void seedAdaptiveTable() throws Exception {
        String resource = "/adaptive_metadata/delta/_delta_log/00000000000000000000.json";
        Path target = Files.createDirectories(directory.resolve("_delta_log"))
            .resolve("00000000000000000000.json");
        try (var input = getClass().getResourceAsStream(resource)) {
            assertNotNull(input, "Missing test fixture " + resource);
            Files.copy(input, target);
        }
    }

    @Test
    void createSnapshotsHaveIndependentOwnersAndOutliveBothTransactions() {
        try (Engine engine = Engine.defaultEngine(Map.of());
                CreateTableTransactionBuilder builder = createBuilder(engine)) {
            CreateTableTransaction transaction = builder.build();
            CommittedTransaction result = transaction.commitWithResult();
            assertEquals(0, result.version());
            try (result; transaction;
                    Snapshot first = result.getPostCommitSnapshot().orElseThrow();
                    Snapshot second = result.getPostCommitSnapshot().orElseThrow()) {
                assertNotSame(first, second);
                transaction.close();
                result.close();
                assertEquals(0, first.version());
                assertEquals(directory.toUri().toString(), first.tableRoot());
                first.close();
                assertEquals(0, second.version());
                assertEquals(1, second.schema().fields().size());
                assertThrows(IllegalStateException.class, result::version);
                assertThrows(IllegalStateException.class, result::getPostCommitSnapshot);
            }
        }
    }

    @Test
    void updateSnapshotContainsCommittedDomainMetadataAfterResultCloses() {
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            createTable(engine);
            Snapshot committed;
            try (Snapshot before = Snapshot.load(engine, directory.toUri().toString());
                    UpdateTableTransactionBuilder builder = before.transactionBuilder(
                        engine, "commit-result-test", "WRITE", true);
                    Transaction transaction = builder.build()) {
                transaction.withDomainMetadataAdded("test", "{\"value\":1}");
                try (CommittedTransaction result = transaction.commitWithResult()) {
                    assertEquals(1, result.version());
                    committed = result.getPostCommitSnapshot().orElseThrow();
                    assertThrows(APIException.class, transaction::commitWithResult);
                }
                assertEquals(0, before.version());
            }
            try (committed) {
                assertEquals(1, committed.version());
                assertEquals("{\"value\":1}", committed.domainMetadata("test").orElseThrow());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitRootCommitsEncodedPathAndMetadata(boolean dataChange) throws Exception {
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            seedAdaptiveTable();
            String root = directory.resolve("root %2a+#.parquet").toUri().toString();
            try (Snapshot before = Snapshot.load(engine, directory.toUri().toString());
                    UpdateTableTransactionBuilder builder = before.transactionBuilder(
                        engine, "commit-result-test", "WRITE", dataChange);
                    Transaction transaction = builder.build()) {
                transaction.withRootManifestFile(root, 1234, 456);
                transaction.withDomainMetadataAdded("root-test", "{\"root\":1}");
                try (CommittedTransaction result = transaction.commitWithResult()) {
                    assertEquals(1, result.version());
                    try (Snapshot snapshot = result.getPostCommitSnapshot().orElseThrow()) {
                        assertEquals(1, snapshot.version());
                    }
                }
            }
            // The root descriptor is not exposed by Snapshot. Check the serialized action.
            ObjectMapper mapper = new ObjectMapper();
            JsonNode checkpoint = null;
            for (String line : Files.readAllLines(
                    directory.resolve("_delta_log/00000000000000000001.json"))) {
                JsonNode action = mapper.readTree(line).get("checkpoint");
                if (action != null) checkpoint = action;
            }
            assertNotNull(checkpoint);
            JsonNode contentRoot = checkpoint.findValue("contentRoot");
            assertNotNull(contentRoot);
            assertEquals(root, contentRoot.path("path").asText());
            assertEquals(456, contentRoot.path("sizeInBytes").asLong());
            try (Snapshot reloaded = Snapshot.load(engine, directory.toUri().toString())) {
                assertEquals(1, reloaded.version());
                assertEquals("{\"root\":1}", reloaded.domainMetadata("root-test").orElseThrow());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void invalidNativeRootConsumesTransaction(boolean invalidUrl) {
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            createTable(engine);
            try (Snapshot snapshot = Snapshot.load(engine, directory.toUri().toString());
                    UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "commit-result-test", "WRITE", true);
                    Transaction transaction = builder.build()) {
                String root = invalidUrl ? "relative.parquet"
                    : directory.resolve("root.parquet").toUri().toString();
                assertThrows(RustKernelException.class,
                    () -> transaction.withRootManifestFile(root, 0, 1));
                assertThrows(APIException.class, transaction::commitWithResult);
                transaction.close();
            }
        }
    }

    @Test
    void negativeFileSizeIsRejectedBeforeConsumingTransaction() {
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            createTable(engine);
            try (Snapshot snapshot = Snapshot.load(engine, directory.toUri().toString());
                    UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "commit-result-test", "WRITE", true);
                    Transaction transaction = builder.build()) {
                assertThrows(IllegalArgumentException.class, () -> transaction.withRootManifestFile(
                    directory.resolve("root.parquet").toUri().toString(), 0, -1));
                assertEquals(1, transaction.commit());
            }
        }
    }

    @Test
    void failedCommitConsumesTransactionWithoutReturningResult() {
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            createTable(engine);
            try (Snapshot snapshot = Snapshot.load(engine, directory.toUri().toString());
                    UpdateTableTransactionBuilder firstBuilder =
                        snapshot.transactionBuilder(engine, "commit-result-test", "WRITE", true);
                    UpdateTableTransactionBuilder staleBuilder =
                        snapshot.transactionBuilder(engine, "commit-result-test", "WRITE", true);
                    Transaction first = firstBuilder.build();
                    Transaction stale = staleBuilder.build()) {
                assertEquals(1, first.commit());
                assertThrows(RustKernelException.class, stale::commitWithResult);
                assertThrows(APIException.class, stale::commitWithResult);
            }
        }
    }
}
