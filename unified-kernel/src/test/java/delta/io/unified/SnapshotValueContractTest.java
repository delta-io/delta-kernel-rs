package delta.io.unified;

import delta.io.unified.snapshot.Add;
import delta.io.unified.snapshot.Metadata;
import delta.io.unified.snapshot.SetTransaction;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class SnapshotValueContractTest {
    @ParameterizedTest
    @ValueSource(strings = {"formatOptions", "configuration", "partitionColumns"})
    void metadataRejectsNullEntriesWithTheFieldName(String field) {
        Map<String, String> invalidMap = new HashMap<>();
        invalidMap.put("key", null);
        NullPointerException error = assertThrows(NullPointerException.class, () -> new Metadata(
            "id", Optional.empty(), Optional.empty(), "parquet",
            field.equals("formatOptions") ? invalidMap : Map.of(), "{}",
            field.equals("partitionColumns") ? Collections.singletonList(null) : List.of(),
            Optional.empty(), field.equals("configuration") ? invalidMap : Map.of()));
        assertTrue(error.getMessage().contains(field), error.getMessage());
    }

    @Test
    void transactionRequiresItsIdAndOptionalContainer() {
        assertEquals(Optional.empty(), new SetTransaction("", 0, Optional.empty()).lastUpdated());
        assertEquals("appId", assertThrows(NullPointerException.class,
            () -> new SetTransaction(null, 0, Optional.empty())).getMessage());
        assertEquals("lastUpdated", assertThrows(NullPointerException.class,
            () -> new SetTransaction("app", 0, null)).getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nullAndAbsentPartitionsHaveTheSameRepresentation(boolean explicitNull) {
        Map<String, String> partitions = new HashMap<>();
        if (explicitNull) partitions.put("nullable", null);
        partitions.put("empty", "");
        var add = new Add("part.parquet", partitions, 1, 1, true, Optional.empty(),
            Optional.empty(), Optional.empty(), OptionalLong.empty(), OptionalLong.empty(),
            Optional.empty());
        assertEquals(Map.of("empty", ""), add.partitionValues());
        partitions.put("later", "change");
        assertEquals(Map.of("empty", ""), add.partitionValues());
        assertThrows(UnsupportedOperationException.class, () -> add.partitionValues().clear());
    }

    @Test
    void histogramCopiesArraysAndPreservesUnits() {
        long[] boundaries = {0, 1024};
        var histogram = Snapshot.FileSizeHistogram.fromArrays(
            boundaries, new long[] {2, 3}, new long[] {500, 8192});
        boundaries[1] = 7;
        assertArrayEquals(new long[] {0, 1024}, histogram.sortedBinBoundariesArray());
        assertArrayEquals(new long[] {2, 3}, histogram.fileCountsArray());
        assertArrayEquals(new long[] {500, 8192}, histogram.totalBytesArray());
        histogram.totalBytesArray()[0] = 0;
        assertEquals(List.of(500L, 8192L), histogram.totalBytes());
    }
}
