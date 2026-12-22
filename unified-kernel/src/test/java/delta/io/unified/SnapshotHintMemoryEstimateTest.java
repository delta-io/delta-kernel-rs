package delta.io.unified;

import delta.io.unified.snapshot.Crc;
import delta.io.unified.snapshot.Add;
import delta.io.unified.snapshot.CheckpointMetadata;
import delta.io.unified.snapshot.CheckpointNonFileAction;
import delta.io.unified.snapshot.LastCheckpointV2;
import delta.io.unified.snapshot.SetTransaction;
import delta.io.unified.snapshot.Sidecar;
import delta.io.unified.internal.SnapshotHintMemoryEstimator;
import java.nio.charset.StandardCharsets;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.Metadata;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import static org.junit.jupiter.api.Assertions.*;

/** Exercises sizing from typed Java values without loading native Kernel. */
class SnapshotHintMemoryEstimateTest {
    private static final Snapshot.Protocol PROTOCOL =
        new Snapshot.Protocol(1, 2, Set.of(), Set.of());

    private static String schema(int fields, String metadata) {
        return "{\"type\":\"struct\",\"fields\":[" + IntStream.range(0, fields)
            .mapToObj(i -> "{\"name\":\"c" + i + "\",\"type\":\"long\",\"nullable\":true,"
                + "\"metadata\":" + metadata + "}")
            .collect(java.util.stream.Collectors.joining(","))
            + "]}";
    }

    private static Metadata metadata(String schema) {
        return new Metadata("table-id", Optional.empty(), Optional.empty(), "parquet", Map.of(),
            schema, List.of(), Optional.empty(), Map.of());
    }

    private static SnapshotHint hint(String schema, List<FileMeta> logs,
            Optional<LastCheckpointHint> checkpoint, Optional<Crc> crc) {
        return new SnapshotHint(10000, SnapshotHintFreshness.LATEST, logs, PROTOCOL,
            metadata(schema), checkpoint, crc);
    }

    private static SnapshotHint hint(String schema) {
        return hint(schema, List.of(), Optional.empty(), Optional.empty());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 128, 1024, 10000})
    void typedHintNeedsNoNativeOwnerAndDoesNotMaterializeASchemaTree(int fields) {
        SnapshotHint value = hint(schema(fields, "{}"));
        long bytes = value.estimateNativeMemory();
        assertTrue(bytes > 0);
        assertEquals(bytes, value.estimateNativeMemory());
        assertTrue(hint(schema(fields + 1, "{}")).estimateNativeMemory() > bytes);
    }

    @Test
    void hintTransferCountsRawUtf8CopiesAndCheckpointSchema() {
        SnapshotHint shortHint = describedHint("description");
        SnapshotHint longHint = describedHint("description plus \u4e2d\uD83D\uDE00");
        long growth = longHint.getMetadata().description().orElseThrow()
            .getBytes(StandardCharsets.UTF_8).length - "description".length();
        assertEquals(growth, transfer(longHint) - transfer(shortHint));
        String checkpointJson = schema(2, "{}");
        SnapshotHint plain = hint(schema(1, "{}"));
        SnapshotHint withCheckpoint = hint(plain.getMetadata().schemaString(), List.of(),
            checkpoint(checkpointJson), Optional.empty());
        assertEquals(128 + 32 + checkpointJson.getBytes(StandardCharsets.UTF_8).length,
            transfer(withCheckpoint) - transfer(plain));
    }

    @Test
    void recursiveFieldsAndMetadataItemsIncreaseTheAllowance() {
        long flat = hint(schema(1, "{}")).estimateNativeMemory();
        String nested = "{\"type\":\"struct\",\"fields\":[{\"name\":\"n\",\"type\":"
            + schema(100, "{}") + ",\"nullable\":true,\"metadata\":{}}]}";
        assertTrue(hint(nested).estimateNativeMemory() > flat);
        assertTrue(hint(schema(1, "{\"items\":[1,2,3],\"nested\":{\"x\":1}}"))
            .estimateNativeMemory() > hint(schema(1, "{\"items\":[],\"nested\":{}}"))
            .estimateNativeMemory());
    }

    @Test
    void logSegmentsAreSizedByMetadataAndPathsRatherThanFileContents() {
        String schema = schema(1, "{}");
        FileMeta small = new FileMeta("file:///table/_delta_log/00000000000000000000.json", 0, 1);
        FileMeta large = new FileMeta(small.location(), 0, Long.MAX_VALUE);
        long one = hint(schema, List.of(small), Optional.empty(), Optional.empty())
            .estimateNativeMemory();
        assertEquals(one, hint(schema, List.of(large), Optional.empty(), Optional.empty())
            .estimateNativeMemory());
        List<FileMeta> logs = IntStream.range(0, 10000)
            .mapToObj(i -> new FileMeta("file:///table/_delta_log/" + i + ".json", 0, 1)).toList();
        assertTrue(hint(schema, logs, Optional.empty(), Optional.empty())
            .estimateNativeMemory() > one);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4, 5, 8191, 8192, 8193, 10000})
    void readLogWorkChargesCapacityAndReplayPaths(int count) {
        // Given equally sized paths so vector capacity and path payload vary independently.
        String path = "file:///table/_delta_log/00000000000000000000.json";
        List<FileMeta> logs = IntStream.range(0, count)
            .mapToObj(i -> new FileMeta(path, 0, 1)).toList();
        SnapshotHint baseline = hint(schema(1, "{}"));
        SnapshotHint value = hint(baseline.getMetadata().schemaString(), logs,
            Optional.empty(), Optional.empty());
        // When the same schema is sized with and without the log segment.
        long growth = SnapshotHintMemoryEstimator.analyze(value).readWorkBytes()
            - SnapshotHintMemoryEstimator.analyze(baseline).readWorkBytes();
        long capacity = count == 0 ? 0 : 1L << (32 - Integer.numberOfLeadingZeros(count - 1));
        // Then even a single log owns one vector slot, plus the root and replay path copies.
        assertEquals(2 * 128 * capacity + (count == 0 ? 0 : 6L * path.length())
            + 2L * count * path.length(), growth);
        // Retained vector slack is separate from the length-based hint-transfer payload.
        var before = SnapshotHintMemoryEstimator.analyze(baseline);
        var after = SnapshotHintMemoryEstimator.analyze(value);
        assertEquals(224 * (capacity - count), after.retainedBytes() - before.retainedBytes()
            - (after.hintTransferBytes() - before.hintTransferBytes())
            - (count == 0 ? 0 : 4L * path.length()));
    }

    @Test
    void crcAndStandaloneCheckpointSchemasAreIncluded() {
        String schema = schema(128, "{}");
        Crc crc = crc(schema).build();
        LastCheckpointHint checkpoint = checkpoint(schema(1024, "{}")).orElseThrow();
        long plain = hint(schema).estimateNativeMemory();
        long withCrc = hint(schema, List.of(), Optional.empty(), Optional.of(crc))
            .estimateNativeMemory();
        assertTrue(withCrc > plain);
        SnapshotHint withCheckpoint = hint(schema, List.of(), Optional.of(checkpoint),
            Optional.of(crc));
        assertTrue(withCheckpoint.estimateNativeMemory() > withCrc);
    }

    @Test
    void estimatesCoverNestedSchemasAndMetadataContainers() {
        String nested = "{\"type\":\"struct\",\"fields\":[{\"name\":\"n\",\"type\":"
            + schema(100, "{}") + ",\"nullable\":true,\"metadata\":{}}]}";
        assertSummary(nested, 103, 2, 132, 0, 0, 0, 0);
        assertSummary(schema(1, "{\"nested\":{\"x\":1},\"items\":[1,2,3],"
            + "\"empty\":{},\"type\":\"long\"}"), 3, 1, 4, 8, 768, 1, 3);
        assertSummary(schema(1, "{\"items\":[[],[1],{},{\"x\":[true,null]}]}"),
            2, 1, 4, 4, 768, 3, 7);
        assertSummary(schema(1, "{\"comment\":\"\u4e2d\uD83D\uDE00\"}"),
            2, 1, 4, 4, 0, 0, 0);
    }

    private static void assertSummary(String schema, long types, long structs, long structCapacity,
            long metadataCapacity, long objectBytes, long arrays, long elements) {
        long utf8 = schema.getBytes(StandardCharsets.UTF_8).length;
        long parsed = 32 + utf8 + 16 * types + 128 * structs + 96 * structCapacity
            + 64 * metadataCapacity + objectBytes + 32 * (arrays + elements);
        long payload = transfer(hint(schema));
        assertEquals(((4096 + parsed + payload) * 110 + 99) / 100,
            hint(schema).estimateNativeMemory());
    }

    @Test
    void aMalformedCheckpointSchemaFailsTheWholeEstimate() {
        LastCheckpointHint checkpoint = checkpoint("{broken").orElseThrow();
        SnapshotHint value = hint(schema(1, "{}"), List.of(), Optional.of(checkpoint),
            Optional.empty());
        assertThrows(IllegalArgumentException.class, value::estimateNativeMemory);
    }

    @Test
    void equalCheckpointContentStillChargesBothSchemas() {
        String schema = schema(128, "{}");
        String decodedCopy = new String(schema.toCharArray());
        assertNotSame(schema, decodedCopy);
        Function<String, SnapshotHint> checkpointHint = checkpointSchema -> hint(schema,
            List.of(), checkpoint(checkpointSchema), Optional.empty());
        SnapshotHint shared = checkpointHint.apply(schema);
        SnapshotHint independent = checkpointHint.apply(decodedCopy);
        assertEquals(shared.estimateNativeMemory(), independent.estimateNativeMemory());
        assertTrue(independent.estimateNativeMemory() > hint(schema).estimateNativeMemory());
        assertEquals(SnapshotHintMemoryEstimator.analyze(shared),
            SnapshotHintMemoryEstimator.analyze(independent));
        assertThrows(IllegalArgumentException.class,
            () -> checkpointHint.apply(schema + "{").estimateNativeMemory());
    }

    @Test
    void utf8SizingMatchesJavaEncodingIncludingUnpairedSurrogates() {
        char[] codeUnits = new char[Character.MAX_VALUE + 1];
        for (int i = 0; i < codeUnits.length; i++) codeUnits[i] = (char) i;
        long empty = transfer(describedHint(""));
        for (String text : List.of("", "ascii".repeat(10000), "\u00e9\u4e2d\uD83D\uDE00",
                "prefix\uD800middle\uDC00suffix", "\uD800", "\uDC00", new String(codeUnits))) {
            assertEquals(text.getBytes(StandardCharsets.UTF_8).length,
                transfer(describedHint(text)) - empty);
        }
    }

    @Test
    void escapedJsonMemberNamesKeepTheSameSchemaCounts() {
        String json = schema(2, "{\"nested\":{\"x\":1},\"items\":[1,2,3]}");
        String escaped = json.replace("\"type\"", "\"\\u0074ype\"")
            .replace("\"metadata\"", "\"\\u006detadata\"");
        long after = hint(escaped).estimateNativeMemory();
        assertTrue(after > hint(json).estimateNativeMemory());
        assertSummary(escaped, 3, 1, 4, 8, 2 * 768, 2, 6);
    }

    @Test
    void cachedFilePlanningFootprintExcludesSchemaAndScalesWithOwnedStats() {
        String schema = schema(1, "{}");
        assertEquals(0, planning(hint(schema)));
        Function<String, SnapshotHint> cached = stats -> {
            Add file = new Add("data.parquet", Map.of("p", "value"), 100, 0, true,
                Optional.of(stats), Optional.empty(), Optional.empty(), OptionalLong.empty(),
                OptionalLong.empty(), Optional.empty());
            Crc crc = crc(schema)
                .withFileStats(Crc.FileStatsState.complete(1, 100, Optional.empty()))
                .withAllFiles(Optional.of(List.of(file))).build();
            return hint(schema, List.of(), Optional.empty(), Optional.of(crc));
        };
        long small = planning(cached.apply("{}"));
        long large = planning(
            cached.apply("x".repeat(10002)));
        assertTrue(small > 0);
        assertEquals(3 * 10000, large - small);
        // An unrelated table-schema change must not multiply the cached Add allowance.
        SnapshotHint first = cached.apply("{}");
        SnapshotHint wider = hint(schema(1000, "{}"), List.of(), Optional.empty(), first.getCrc());
        assertEquals(small, planning(wider));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 128, 10000})
    void combinedSizingPreservesCopiesAndInputLengths(int fields) {
        String json = schema(fields, "{\"comment\":\"\u4e2d\",\"items\":[1,2,3]}");
        List<FileMeta> logs = List.of(new FileMeta("file:///table/\u4e2d.json", 0, 1),
            new FileMeta("file:///table/\uD83D\uDE00.json", 0, 1));
        Add file = new Add("data.parquet", Map.of("p", "value"), 100, 0, true,
            Optional.of("{\"numRecords\":1}"), Optional.empty(), Optional.empty(),
            OptionalLong.empty(), OptionalLong.empty(), Optional.empty());
        for (int checkpointKind = 0; checkpointKind < 3; checkpointKind++) {
            String checkpointJson = checkpointKind == 1 ? json : schema(3, "{}");
            Optional<LastCheckpointHint> checkpoint = checkpointKind == 0 ? Optional.empty()
                : checkpoint(checkpointJson);
            for (boolean cached : List.of(false, true)) {
                Crc crc = crc(new String(json))
                    .withFileStats(Crc.FileStatsState.complete(1, 100, Optional.empty()))
                    .withAllFiles(cached ? Optional.of(List.of(file)) : Optional.empty()).build();
                SnapshotHint value = hint(json, logs, checkpoint, Optional.of(crc));
                var result = SnapshotHintMemoryEstimator.analyze(value);
                // Then internal sizing is raw while the public estimate keeps its default margin.
                long raw = result.retainedBytes();
                assertEquals((raw * 11 + 9) / 10, value.estimateNativeMemory());
                var complete = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.allStruct());
                assertEquals(result.retainedBytes(), complete.retainedBytes());
                assertEquals(result.hintTransferBytes(), complete.hintTransferBytes());
                assertTrue(complete.readWorkBytes() > result.readWorkBytes());
                assertTrue(complete.completeRead());
                assertFalse(result.completeRead());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 8, 32, 128, 512, 10000})
    void readBucketsReuseRetainedSizingAndRespectStatisticsSelection(int fields) {
        // Given a typed hint whose primitive fields each have a small metadata map.
        SnapshotHint value = configured(hint(schema(fields, "{\"key\":1}")),
            Map.of("delta.dataSkippingNumIndexedCols", "-1"));
        // When no statistics and all indexed statistics are sized from the same schema tokens.
        var none = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.structColumns(List.of()));
        var all = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.allStruct());
        long raw = value.getMetadata().schemaString().getBytes(StandardCharsets.UTF_8).length;
        long scan = 384 + IntStream.range(0, fields)
            .mapToLong(i -> 384 + 2 * ("c" + i).length() + 144 + 3).sum();
        // Then raw construction and the full physical schema remain even with no selected stats.
        assertEquals(80 * 1024 + 4 * raw + scan, none.readWorkBytes());
        assertEquals(value.estimateNativeMemory(), (all.retainedBytes() * 11 + 9) / 10);
        assertEquals(none.retainedBytes(), all.retainedBytes());
        assertEquals(none.hintTransferBytes(), all.hintTransferBytes());
        assertTrue(all.completeRead());
        if (fields == 0) assertEquals(none.readWorkBytes(), all.readWorkBytes());
        else assertTrue(all.readWorkBytes() > none.readWorkBytes());
    }

    @ParameterizedTest
    @ValueSource(strings = {"crc", "checkpoint"})
    void laggingCachedSourcesChargeTheMixedPlanAllowance(String source) {
        // Given identical hints whose cached source is current or one version behind.
        String json = schema(1, "{}");
        Function<Long, SnapshotHint> value = version -> source.equals("crc")
            ? hint(json, List.of(), Optional.empty(), Optional.of(crc(json, version)
                .withAllFiles(Optional.of(List.of())).build()))
            : hint(json, List.of(), checkpoint(json, version), Optional.empty());
        // When sizing current and lagging sources without log-path or cached-row differences.
        long current = SnapshotHintMemoryEstimator.analyze(value.apply(10000L)).readWorkBytes();
        long lagging = SnapshotHintMemoryEstimator.analyze(value.apply(9999L)).readWorkBytes();
        // Then only the additional mixed-source plan contributes to read work.
        assertEquals(256 * 1024, lagging - current);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void onlyCurrentAllFilesCrcSkipsReplayLogCopies(boolean cached) {
        // Given the same CRC and log count, with only a non-first log path growing.
        String json = schema(1, "{}");
        Crc crc = crc(json).withAllFiles(cached ? Optional.of(List.of()) : Optional.empty())
            .build();
        Function<String, SnapshotHint> value = path -> hint(json,
            List.of(new FileMeta("file:///table/first.json", 0, 1), new FileMeta(path, 0, 1)),
            Optional.empty(), Optional.of(crc));
        // When a replay path grows by 4096 UTF-8 bytes.
        long before = SnapshotHintMemoryEstimator.analyze(value.apply("log")).readWorkBytes();
        long after = SnapshotHintMemoryEstimator.analyze(value.apply("log" + "x".repeat(4096)))
            .readWorkBytes();
        // Then replay owns two copies; a current all-files CRC does not replay the log.
        assertEquals(cached ? 0 : 2 * 4096, after - before);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void physicalNamesContributeToLeafAndEnclosingStatistics(boolean nested) {
        // Given a mapped leaf or struct whose physical name grows, with logical names unchanged.
        Function<String, SnapshotHint> value = physical -> {
            String json = schema(1, "{\"delta.columnMapping.physicalName\":\"" + physical + "\"}");
            if (nested) json = json.replace("\"type\":\"long\"", "\"type\":" + schema(1, "{}"));
            return hint(json);
        };
        SnapshotHint before = value.apply("p");
        SnapshotHint after = value.apply("p" + "x".repeat(4096));
        long rawGrowth = after.getMetadata().schemaString().getBytes(StandardCharsets.UTF_8).length
            - before.getMetadata().schemaString().getBytes(StandardCharsets.UTF_8).length;
        // When all native statistics schemas include the mapped field.
        long growth = SnapshotHintMemoryEstimator.analyze(after, StatsOptions.allStruct())
            .readWorkBytes() - SnapshotHintMemoryEstimator.analyze(before, StatsOptions.allStruct())
                .readWorkBytes();
        // Then charge raw JSON, five metadata copies, and both physical-name copies per schema.
        long statisticsNames = 32L * 2 * 3 * 4096;
        assertEquals(4 * rawGrowth + 5L * 4096 + statisticsNames, growth);
    }

    @ParameterizedTest
    @ValueSource(strings = {"array", "map", "boolean", "binary", "string", "decimal(12,2)",
        "timestamp_ntz"})
    void statisticsMinMaxEligibilityMatchesTheNativeMixedTypeGrid(String type) {
        // Given one selected field from the mixed-type native scan regression.
        String typeJson = switch (type) {
            case "array" -> "{\"type\":\"array\",\"elementType\":\"long\",\"containsNull\":true}";
            case "map" -> "{\"type\":\"map\",\"keyType\":\"string\","
                + "\"valueType\":\"long\",\"valueContainsNull\":true}";
            default -> "\"" + type + "\"";
        };
        SnapshotHint value = hint(schema(1, "{}")
            .replace("\"type\":\"long\"", "\"type\":" + typeJson));
        boolean bounds = Set.of("string", "decimal(12,2)", "timestamp_ntz").contains(type);
        long entries = 6 + (bounds ? 6 : 0);
        long names = "numRecordstightBoundsnullCount".length() + 2
            + (bounds ? "minValuesmaxValues".length() + 4 : 0);
        // When comparing all indexed statistics with an otherwise identical scan without stats.
        long growth = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.allStruct())
            .readWorkBytes() - SnapshotHintMemoryEstimator.analyze(value,
                StatsOptions.structColumns(List.of())).readWorkBytes();
        // Then only eligible types pay for min/max; every selected field pays for null counts.
        assertEquals(32 * (3 * 16 * entries + 3 * names), growth);
    }

    @Test
    void readMetadataStringsCountDecodedUtf8WithoutChangingRetainedCounts() {
        // Given escaped JSON values with nullable string arrays and nested metadata.
        SnapshotHint plain = hint(schema(1, "{}"));
        SnapshotHint annotated = hint(schema(1,
            "{\"comment\":\"\u00e9\u4e2d\ud83d\ude00\","
                + "\"names\":[\"\u00e9\",null,\"\ud83d\ude00\"]}"));
        long rawGrowth = annotated.getMetadata().schemaString().getBytes(StandardCharsets.UTF_8)
            .length - plain.getMetadata().schemaString().getBytes(StandardCharsets.UTF_8).length;
        // 27 decoded UTF-8 bytes, two map entries at 144 bytes and four array slots at 32 bytes.
        long metadata = 27 + 2 * 144 + 4 * 32;
        // When sizing both hints with the same statistics selection.
        var before = SnapshotHintMemoryEstimator.analyze(plain, StatsOptions.allStruct());
        var after = SnapshotHintMemoryEstimator.analyze(annotated, StatsOptions.allStruct());
        // Then metadata appears in the scan and four derived copies, alongside raw JSON growth.
        assertEquals(4 * rawGrowth + 5 * metadata, after.readWorkBytes() - before.readWorkBytes());
    }

    @Test
    void unsupportedMemberOrderingKeepsTheConservativeReadFallback() {
        // Given valid schema JSON with the field name following its nested type.
        String json = "{\"type\":\"struct\",\"fields\":[{\"type\":" + schema(1, "{}")
            + ",\"name\":\"late\",\"nullable\":true,\"metadata\":{}}]}";
        SnapshotHint value = hint(json);
        // When statistics paths cannot be resolved during the single streaming pass.
        var sizing = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.allStruct());
        // Then retained sizing remains usable, but admission must reject incomplete read sizing.
        assertFalse(sizing.completeRead());
        assertEquals(value.estimateNativeMemory(), (sizing.retainedBytes() * 11 + 9) / 10);
    }

    @ParameterizedTest
    @ValueSource(strings = {"c35", "`c35`", " c35 ", "c35,", "c35..", "", " , ",
        "1st_col", "gr\u00f6\u00dfe", "`gr\u00f6\u00dfe`", "`unterminated", "c35;", "c35,`c``36`"})
    void statisticsPropertyFollowsKernelParsing(String property) {
        // Given the same schema and property that the native scan consumes.
        SnapshotHint value = configured(hint(schema(40, "{}")),
            Map.of("delta.dataSkippingStatsColumns", property));
        List<List<String>> expected = switch (property) {
            case "c35", "`c35`", " c35 ", "c35,", "c35,`c``36`" -> List.of(List.of("c35"));
            case "", " , ", "c35..", "`gr\u00f6\u00dfe`" -> List.of();
            default -> IntStream.range(0, 32).mapToObj(i -> List.of("c" + i)).toList();
        };
        // When all-indexed sizing resolves the table property without Spark's SQL parser.
        var actual = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.allStruct());
        // Then its scan allowance equals the explicitly selected native columns.
        assertEquals(SnapshotHintMemoryEstimator.analyze(value,
            StatsOptions.structColumns(expected)), actual);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-2", " 1", "not-a-number", "9223372036854775808", "\u0661"})
    void invalidIndexedLimitsUseTheKernelDefault(String limit) {
        // Given an invalid property, which Kernel ignores rather than treating as unlimited.
        SnapshotHint value = configured(hint(schema(40, "{}")),
            Map.of("delta.dataSkippingNumIndexedCols", limit));
        // When the hint supplies the indexed limit.
        var actual = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.allStruct());
        // Then exactly the default first 32 fields are charged.
        var first32 = IntStream.range(0, 32).mapToObj(i -> List.of("c" + i)).toList();
        assertEquals(SnapshotHintMemoryEstimator.analyze(value,
            StatsOptions.structColumns(first32)), actual);
    }

    private static SnapshotHint configured(SnapshotHint hint, Map<String, String> configuration) {
        Metadata source = hint.getMetadata();
        Metadata metadata = new Metadata(source.id(), source.name(), source.description(),
            source.formatProvider(), source.formatOptions(), source.schemaString(),
            source.partitionColumns(), source.createdTime(), configuration);
        return new SnapshotHint(hint.getVersion(), hint.getFreshness(), hint.getLogFiles(),
            hint.getProtocol(), metadata, hint.getLastCheckpoint(), hint.getCrc());
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"type\":\"struct\",\"fields\":[{\"type\":\"long\"}]}",
        "{\"type\":\"struct\",\"fields\":[{\"name\":\"missing_type\"}]}"})
    void missingFieldMembersRequireIncompleteReadFallback(String schema) {
        // Given an incomplete schema field.
        SnapshotHint value = hint(schema);
        // When the scan accumulator cannot identify every field.
        var sizing = SnapshotHintMemoryEstimator.analyze(value, StatsOptions.allStruct());
        // Then it never claims complete read-work coverage.
        assertFalse(sizing.completeRead());
    }

    @Test
    void publicSizingHasOnlyTheNoArgumentEntryPoint() {
        var methods = java.util.Arrays.stream(SnapshotHint.class.getDeclaredMethods())
            .filter(method -> method.getName().equals("estimateNativeMemory")).toList();
        assertEquals(1, methods.size());
        assertEquals(0, methods.get(0).getParameterCount());
    }

    @Test
    void malformedSchemaIsAnExplicitEstimationFailure() {
        assertThrows(IllegalArgumentException.class, () -> hint("{broken").estimateNativeMemory());
    }

    private static long transfer(SnapshotHint value) {
        return SnapshotHintMemoryEstimator.analyze(value).hintTransferBytes();
    }

    private static long planning(SnapshotHint value) {
        SnapshotHint uncached = hint(value.getMetadata().schemaString(), value.getLogFiles(),
            value.getLastCheckpoint(), Optional.empty());
        return SnapshotHintMemoryEstimator.analyze(value).readWorkBytes()
            - SnapshotHintMemoryEstimator.analyze(uncached).readWorkBytes();
    }

    private static Optional<LastCheckpointHint> checkpoint(String schemaJson) {
        return checkpoint(schemaJson, 10000);
    }

    private static Optional<LastCheckpointHint> checkpoint(String schemaJson, long version) {
        return Optional.of(new LastCheckpointHint(version, 0, OptionalLong.empty(),
            OptionalLong.empty(), OptionalLong.empty(), Optional.of(schemaJson),
            Optional.empty(), Optional.empty(), Optional.empty()));
    }

    private static Crc.Builder crc(String schemaJson) {
        return crc(schemaJson, 10000);
    }

    private static Crc.Builder crc(String schemaJson, long version) {
        return Crc.builder(version).withMetadata(metadata(schemaJson)).withProtocol(PROTOCOL)
            .withFileStats(Crc.FileStatsState.complete(0, 0, Optional.empty()))
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.COMPLETE, List.of()))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.COMPLETE, List.of()));
    }

    private static SnapshotHint describedHint(String description) {
        Metadata metadata = new Metadata("table-id", Optional.empty(), Optional.of(description),
            "parquet", Map.of(), schema(1, "{}"), List.of(), Optional.empty(), Map.of());
        return new SnapshotHint(10000, SnapshotHintFreshness.LATEST, List.of(), PROTOCOL, metadata,
            Optional.empty(), Optional.empty());
    }

    private static SnapshotHint withCrc(Crc value) {
        return hint(value.getMetadata().schemaString(), List.of(), Optional.empty(),
            Optional.of(value));
    }

    private static SnapshotHint withCheckpoint(LastCheckpointV2 v2, Optional<String> checksum,
            Optional<Map<String, String>> tags) {
        LastCheckpointHint checkpoint = new LastCheckpointHint(10000, 0, OptionalLong.empty(),
            OptionalLong.empty(), OptionalLong.empty(), Optional.empty(), checksum, tags,
            Optional.of(v2));
        return hint(schema(1, "{}"), List.of(), Optional.of(checkpoint), Optional.empty());
    }

    private static LastCheckpointV2 v2(String path, List<Sidecar> sidecars,
            List<CheckpointNonFileAction> actions) {
        return new LastCheckpointV2(path, OptionalLong.empty(), OptionalLong.empty(),
            Optional.of(sidecars), Optional.of(actions));
    }

    private static SnapshotHint withAction(CheckpointNonFileAction action) {
        return withCheckpoint(v2("checkpoint.json", List.of(), List.of(action)),
            Optional.empty(), Optional.empty());
    }

    private static SnapshotHint withAdd(Optional<Map<String, Optional<String>>> tags,
            Optional<DeletionVectorDescriptor> dv, Optional<String> provider) {
        Add add = new Add("part.parquet", Map.of(), 100, 0, true, Optional.empty(), tags, dv,
            OptionalLong.empty(), OptionalLong.empty(), provider);
        return withCrc(crc(schema(1, "{}")).withAllFiles(Optional.of(List.of(add))).build());
    }

    private static Arguments payload(String name, Function<String, SnapshotHint> makeHint) {
        return Arguments.of(name, makeHint);
    }

    static Stream<Arguments> stringPayloads() {
        return Stream.of(
            payload("checkpoint path", text -> withCheckpoint(v2(text, List.of(), List.of()),
                Optional.empty(), Optional.empty())),
            payload("checkpoint checksum", text -> withCheckpoint(
                v2("checkpoint.json", List.of(), List.of()), Optional.of(text), Optional.empty())),
            payload("checkpoint tags", text -> withCheckpoint(
                v2("checkpoint.json", List.of(), List.of()), Optional.empty(),
                Optional.of(Map.of("key", text)))),
            payload("sidecar path", text -> withCheckpoint(v2("checkpoint.json",
                List.of(new Sidecar(text, 0, 0, Optional.empty())), List.of()),
                Optional.empty(), Optional.empty())),
            payload("sidecar tags", text -> withCheckpoint(v2("checkpoint.json",
                List.of(new Sidecar("sidecar.parquet", 0, 0, Optional.of(Map.of("key", text)))),
                List.of()), Optional.empty(), Optional.empty())),
            payload("metadata action", text -> withAction(CheckpointNonFileAction.metadata(
                describedHint(text).getMetadata()))),
            payload("protocol action", text -> withAction(CheckpointNonFileAction.protocol(
                new Snapshot.Protocol(3, 7, Set.of(text), Set.of())))),
            payload("transaction action", text -> withAction(CheckpointNonFileAction.transaction(
                new SetTransaction(text, 0, Optional.empty())))),
            payload("domain action", text -> withAction(CheckpointNonFileAction.domainMetadata(
                new Snapshot.DomainMetadata("domain", text, false)))),
            payload("checkpoint metadata action", text -> withAction(
                CheckpointNonFileAction.checkpointMetadata(
                    new CheckpointMetadata(10000, Optional.of(Map.of("key", text)))))),
            payload("CRC transaction ID", text -> withCrc(crc(schema(1, "{}"))
                .withTransactionId(Optional.of(text)).build())),
            payload("CRC set transaction", text -> withCrc(crc(schema(1, "{}"))
                .withSetTransactions(new Crc.SetTransactionState(Crc.CollectionStateKind.COMPLETE,
                    List.of(new SetTransaction(text, 0, Optional.empty())))).build())),
            payload("CRC domain", text -> withCrc(crc(schema(1, "{}"))
                .withDomainMetadata(new Crc.DomainMetadataState(Crc.CollectionStateKind.COMPLETE,
                    List.of(new Snapshot.DomainMetadata(text, "{}", false)))).build())),
            payload("absent Add tag value", text -> withAdd(
                Optional.of(Map.of(text, Optional.empty())), Optional.empty(), Optional.empty())),
            payload("present Add tag value", text -> withAdd(
                Optional.of(Map.of("key", Optional.of(text))), Optional.empty(), Optional.empty())),
            payload("deletion vector", text -> withAdd(Optional.empty(), Optional.of(
                new DeletionVectorDescriptor(
                    DeletionVectorDescriptor.StorageType.PERSISTED_ABSOLUTE,
                    text, Optional.empty(), 0, 0)), Optional.empty())),
            payload("clustering provider", text -> withAdd(
                Optional.empty(), Optional.empty(), Optional.of(text))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stringPayloads")
    void everyOptionalPayloadChargesItsUtf8Growth(
            String name, Function<String, SnapshotHint> makeHint) {
        SnapshotHint small = makeHint.apply("a");
        SnapshotHint large = makeHint.apply("a".repeat(101));
        assertEquals(100, transfer(large) - transfer(small), name);
        assertEquals(110, large.estimateNativeMemory() - small.estimateNativeMemory(), name);
        if (name.contains("Add") || name.equals("deletion vector")
                || name.equals("clustering provider")) {
            assertEquals(3 * 100, planning(large) - planning(small), name);
        }
    }

    @Test
    void bothHistogramPayloadsChargeEveryLong() {
        Function<Integer, SnapshotHint> histogram = count -> {
            List<Long> bins = IntStream.range(0, count).mapToObj(i -> (long) i).toList();
            return withCrc(crc(schema(1, "{}"))
                .withFileStats(Crc.FileStatsState.complete(0, 0,
                    Optional.of(new Snapshot.FileSizeHistogram(bins, bins, bins))))
                .withDeletedRecordCountsHistogram(Optional.of(
                    new Crc.DeletedRecordCountsHistogram(new long[count]))).build());
        };
        assertEquals(4 * 8 * 100, transfer(histogram.apply(101)) - transfer(histogram.apply(1)));
        assertEquals(2 * 128, transfer(histogram.apply(0))
            - transfer(withCrc(crc(schema(1, "{}")).build())));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " \n ", "null", "[]", "1", "{} {}", "{} []", "{broken"})
    void rejectsInvalidSchemaRootsIncludingIndependentCheckpoints(String invalid) {
        assertThrows(IllegalArgumentException.class, () -> hint(invalid).estimateNativeMemory());
        SnapshotHint checkpointHint = hint(schema(1, "{}"), List.of(), checkpoint(invalid),
            Optional.empty());
        assertThrows(IllegalArgumentException.class, checkpointHint::estimateNativeMemory);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void tokenCountingAcceptsLongNamesAndNumericTokens(boolean checkpointOnly) {
        String unusual = schema(1, "{\"" + "k".repeat(50001) + "\":0."
            + "0".repeat(1001) + "}");
        SnapshotHint value = checkpointOnly
            ? hint(schema(1, "{}"), List.of(), checkpoint(unusual), Optional.empty())
            : hint(unusual);
        assertTrue(value.estimateNativeMemory() > unusual.length());
    }
}
