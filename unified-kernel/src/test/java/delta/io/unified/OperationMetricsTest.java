package delta.io.unified;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.APIException;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OperationMetricsTest {
    @TempDir Path directory;

    @Test
    void createAndUpdatePersistMetricsAndRejectUseAfterConsumption() throws Exception {
        StructType schema = new StructType(List.of(
            new StructField("id", DataType.Primitive.LONG, true, Map.of())));
        try (Engine engine = Engine.defaultEngine(Map.of())) {
            try (CreateTableTransactionBuilder builder = CreateTableTransactionBuilder.create(
                    engine, directory.toUri().toString(), schema, "metrics-test", true);
                    CreateTableTransaction transaction = builder.build()) {
                setMetrics(transaction::withOperationMetrics);
                assertEquals(0, transaction.commit());
                assertThrows(APIException.class, () -> transaction.withOperationMetrics(Map.of()));
            }
            assertEquals(expectedMetrics(), committedMetrics(0));
            try (Snapshot snapshot = Snapshot.load(engine, directory.toUri().toString());
                    UpdateTableTransactionBuilder builder = snapshot.transactionBuilder(
                        engine, "metrics-test", "WRITE", true);
                    Transaction transaction = builder.build()) {
                setMetrics(transaction::withOperationMetrics);
                transaction.withOperationMetrics(Map.of());
                assertEquals(1, transaction.commit());
                assertThrows(APIException.class, () -> transaction.withOperationMetrics(Map.of()));
            }
            assertEquals(new ObjectMapper().valueToTree(Map.of()), committedMetrics(1));
        }
    }

    private void setMetrics(Consumer<Map<String, String>> setter) {
        Map<String, String> metrics = new HashMap<>();
        metrics.put("numOutputRows", null);
        metrics.put("numOutputBytes", Long.toString(Long.MAX_VALUE));
        setter.accept(Map.of("old", "1"));
        setter.accept(metrics);
        metrics.clear();
        assertThrows(NullPointerException.class, () -> setter.accept(null));
        metrics.put(null, "invalid");
        assertThrows(NullPointerException.class, () -> setter.accept(metrics));
    }

    private JsonNode expectedMetrics() {
        Map<String, String> expected = new HashMap<>();
        expected.put("numOutputRows", null);
        expected.put("numOutputBytes", Long.toString(Long.MAX_VALUE));
        return new ObjectMapper().valueToTree(expected);
    }

    private JsonNode committedMetrics(long version) throws Exception {
        Path log = directory.resolve("_delta_log").resolve(String.format("%020d.json", version));
        ObjectMapper json = new ObjectMapper();
        for (String line : Files.readAllLines(log)) {
            JsonNode action = json.readTree(line);
            if (action.has("commitInfo")) {
                return action.get("commitInfo").path("operationMetrics");
            }
        }
        throw new AssertionError("CommitInfo is missing from " + log);
    }
}
