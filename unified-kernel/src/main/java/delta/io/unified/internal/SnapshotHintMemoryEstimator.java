package delta.io.unified.internal;

import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotHint;
import delta.io.unified.StatsOptions;
import delta.io.unified.snapshot.Add;
import delta.io.unified.snapshot.CheckpointMetadata;
import delta.io.unified.snapshot.CheckpointNonFileAction;
import delta.io.unified.snapshot.Crc;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.Metadata;
import delta.io.unified.snapshot.SetTransaction;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.JsonStreamContext;
import com.fasterxml.jackson.core.StreamReadConstraints;
import java.io.IOException;
import java.util.IdentityHashMap;
import java.util.Map;

/**
 * Estimates retained native Snapshot allocations from typed hint values.
 * Counts owned records, strings, schema items and cached-Add capacity.
 *
 * <p>High-level formula, in bytes:
 * <pre>{@code
 * string(s) = 32 + utf8Bytes(s)
 * metadataContainers = 64 * fieldMetadataCapacity
 *                    + sum(object(n) for nested metadata objects)
 *                    + 32 * (nonEmptyArrays + arrayElements)
 * object(n) = 0 when empty; 768 when n <= 11; otherwise 640 + 112 * n
 * parsedSchema = string(schemaJson) + 16 * typeEntries
 *              + 128 * structs + 96 * structFieldCapacity + metadataContainers
 *
 * hintPayload = recordAllowances + sum(string(s) for each owned string except checkpoint schema)
 *             + 64 * hintMapEntries + 8 * histogramLongs
 * retainedPayload = hintPayload - 576 * cachedAdds
 *                 + 352 * cachedAddCapacity  // next power of two, minimum 4 when nonempty
 * retained = 4 KiB + retainedPayload + 224 * spareLogSlots + 4 * maxLogPathBytes
 *          + parsedSchema(table) + optional parsedSchema(checkpoint)
 * // All sizing buckets are unpadded; the public retained-only estimate adds ten percent.
 *
 * hintTransfer = hintPayload + optional string(checkpointSchema)  // no parsed schemas
 * // Transfer footprint is a separate candidate for transient work, not part of retained.
 *
 * cachedFilePlanning = sum(8 KiB + addPayload(file)) over CRC cached files
 * readWork = 80 KiB + scanAndStatisticsSchemas + 4 * rawSchemaBytes
 *          + temporaryLogCapacityAndPaths + cachedFileCopies + mixedSourcePlans
 * }</pre>
 *
 * <p>The payload walk covers the hint, log files, metadata, protocol, checkpoint and CRC.
 * Input records use 128 bytes for small records, 224 for log files and 576 for cached Adds.
 * Retained cached Adds replace the input-record charge with the capacity allowance above.
 * Each retained Metadata record includes its raw schema string. Reconstruction retains the parsed
 * logical schema; derived schemas are initialized on demand. Schema type entries count fields
 * and complex-type nodes.
 *
 * <p>Read work has no headroom. Cached-file copies include three payload copies and two 8-KiB
 * literal-row allowances per CRC Add. Scan sizing uses the supplied statistics options and the
 * hint's table properties. Callers add their work margin and the separate input-transfer bucket.
 */
public final class SnapshotHintMemoryEstimator {
    // Counting needs token boundaries, not numeric conversion or materialized string values.
    private static final JsonFactory JSON = JsonFactory.builder()
        .streamReadConstraints(StreamReadConstraints.builder()
            .maxNameLength(Integer.MAX_VALUE).maxNumberLength(Integer.MAX_VALUE).build())
        .build();
    private static final long SNAPSHOT_BASE_BYTES = 4 * 1024;
    // Fixed scan-plan and binding work also needs coverage when schema/file terms are small.
    private static final long READ_BASE_BYTES = 80 * 1024;
    private static final long MIXED_SOURCE_PLAN_BYTES = 256 * 1024;
    private static final int SCHEMA_INPUT_COPIES = 4;
    private static final int TEMP_LOG_SLOT_BYTES = 128;
    private static final int FIRST_LOG_PATH_COPIES = 6;
    private static final int CACHED_PAYLOAD_COPIES = 3;
    private static final int CACHED_PLAN_ROW_COPIES = 2;
    private static final int RECORD_BYTES = 128;
    private static final int LOG_FILE_BYTES = 224;
    // Table/log roots and retained latest-file metadata own additional URL storage.
    // The longest listed path bounds their lengths without changing the public hint API.
    private static final int RETAINED_PATH_COPIES = 4;
    // Add records own more optional fields and maps than the smaller action records.
    private static final int ADD_RECORD_BYTES = 576;
    // CRC Adds become typed literal rows in the scan plan and its simultaneous encoding.
    // Per-copy planning allowance; retained Add records keep the smaller record allowance.
    private static final int ADD_PLAN_RECORD_BYTES = 8 * 1024;
    // FFI collects fallible Add conversions into a Vec that grows geometrically.
    // This allowance includes spare record slots and small per-Add container overhead.
    private static final int RETAINED_ADD_SLOT_BYTES = 352;
    private static final int STRING_BYTES = 32;
    private static final int MAP_ENTRY_BYTES = 64;
    // Calibrated per-item allowances, independent of Rust collection capacity calculations.
    // Reconstruction parses the logical schema; physical and partition-filtered schemas are lazy.
    // Raw schema JSON is charged separately for each Metadata record.
    // Shared schema fields retain an Arc allocation header.
    private static final long SCHEMA_TYPE_BYTES = 16;
    private static final long STRUCT_BASE_BYTES = 128;
    private static final long STRUCT_FIELD_SLOT_BYTES = 96;
    // Field metadata uses hash maps; nested JSON objects use serde_json containers.
    // The minimum map capacity covers a small field-metadata map's allocation.
    private static final long METADATA_SLOT_BYTES = 64;
    private static final long NESTED_METADATA_ENTRY_BYTES = 112;
    private static final long METADATA_OBJECT_BYTES = 640;
    private static final long SMALL_METADATA_OBJECT_BYTES = 768;
    private static final long METADATA_ARRAY_SLOT_BYTES = 32;

    private record SchemaSize(long encodedBytes, long parsedBytes) {}

    private record SchemaCounts(long utf8Bytes, long typeEntries, long structs,
            long structFieldCapacity,
            long fieldMetadataCapacity, long nestedObjectBytes,
            long nonEmptyMetadataArrays, long metadataArrayElements) {}

    /**
     * Unpadded native byte buckets from one hint walk. Callers apply their headroom once to
     * the combined allowance; no bucket includes a percentage margin.
     * completeRead is false when scan statistics selection was not supplied or could not be sized.
     */
    public record Sizing(long retainedBytes, long readWorkBytes, long hintTransferBytes,
            boolean completeRead) {
        /** Reject negative bucket sizes before admission can use them. */
        public Sizing {
            if (retainedBytes < 0 || readWorkBytes < 0 || hintTransferBytes < 0) {
                throw new IllegalArgumentException(
                    "Native memory byte buckets must be nonnegative");
            }
        }
    }

    private SnapshotHintMemoryEstimator() {}

    /**
     * Computes retained and transfer sizing with partial read work. The statistics-schema allowance
     * is omitted and completeRead is false; callers must supply their incomplete-input fallback.
     */
    public static Sizing analyze(SnapshotHint hint) {
        return analyze(hint, (SnapshotHintScanMemoryEstimator) null);
    }

    /**
     * Computes all three buckets in the same schema/hint walk. The connector supplies its existing
     * resolved statistics selection; no schema counts or sizing request are exposed on the hint.
     * The hint's metadata supplies the indexed limit and explicit statistics-column property.
     */
    public static Sizing analyze(SnapshotHint hint, StatsOptions statistics) {
        return analyze(hint, new SnapshotHintScanMemoryEstimator(statistics,
            hint.getMetadata().configuration(), hint.getMetadata().partitionColumns()));
    }

    private static Sizing analyze(SnapshotHint hint, SnapshotHintScanMemoryEstimator scan) {
        Walk walk = new Walk();
        String schemaJson = hint.getMetadata().schemaString();
        SchemaSize tableSchema = sizeOf(summarizeSchema(schemaJson, scan));
        // Seed only the retained-size cache; the table's scan walk always runs explicitly above.
        walk.schemaSizes.put(schemaJson, tableSchema);
        walk.parsedSchemaBytes = tableSchema.parsedBytes();
        walk.hintPayload(hint);
        long retainedPayload = Math.addExact(walk.bytes, walk.retainedAddAdjustment);
        long logCount = hint.getLogFiles().size();
        // LogSegmentFiles retains a geometrically grown vector, including its unused slots.
        retainedPayload = Math.addExact(retainedPayload, Math.multiplyExact(
            powerOfTwoCapacity(logCount) - logCount, LOG_FILE_BYTES));
        retainedPayload = Math.addExact(retainedPayload,
            Math.multiplyExact(walk.maxLogPathBytes, RETAINED_PATH_COPIES));
        return new Sizing(Math.addExact(SNAPSHOT_BASE_BYTES,
                Math.addExact(retainedPayload, walk.parsedSchemaBytes)),
            readWork(hint, walk, tableSchema, scan),
            Math.addExact(walk.bytes, walk.checkpointSchemaBytes), scan != null && scan.complete());
    }

    private static long readWork(SnapshotHint hint, Walk walk, SchemaSize tableSchema,
            SnapshotHintScanMemoryEstimator scan) {
        // Read work = 80 KiB + scan/statistics schemas + 4 * raw schema input bytes
        //           + temporary log capacity/paths + cached-file copies + mixed-source plans.
        // Retained state and hint input buffers are separate buckets, so margins apply once.
        long schemaBytes = tableSchema.encodedBytes() - STRING_BYTES;
        if (walk.checkpointSchemaBytes != 0) {
            schemaBytes = Math.addExact(schemaBytes, walk.checkpointSchemaBytes - STRING_BYTES);
        }
        boolean cachedCurrent = hint.getCrc().filter(crc -> crc.getAllFiles().isPresent()
            && crc.getVersion() == hint.getVersion()).isPresent();
        boolean mixed = hint.getCrc().filter(crc -> crc.getAllFiles().isPresent())
            .map(crc -> hint.getVersion() > crc.getVersion()).orElseGet(() ->
                hint.getLastCheckpoint().filter(cp -> hint.getVersion() > cp.getVersion())
                    .isPresent());
        long logCount = hint.getLogFiles().size();
        long logCapacity = powerOfTwoCapacity(logCount);
        long cachedPayload = Math.subtractExact(walk.cachedFilePlanningBytes,
            Math.multiplyExact(walk.cachedFileCount, ADD_PLAN_RECORD_BYTES));
        long cachedWork = Math.addExact(Math.multiplyExact(cachedPayload, CACHED_PAYLOAD_COPIES),
            Math.multiplyExact(walk.cachedFileCount,
                (long) CACHED_PLAN_ROW_COPIES * ADD_PLAN_RECORD_BYTES));
        // File replay also clones a pruned log segment before building its ScanFile list.
        // A current all-files CRC skips that commit-replay arm.
        long result = READ_BASE_BYTES;
        for (long bytes : new long[] {
                scan == null ? 0 : scan.bytes(), Math.multiplyExact(schemaBytes, SCHEMA_INPUT_COPIES),
                Math.multiplyExact(logCapacity,
                    cachedCurrent ? TEMP_LOG_SLOT_BYTES : 2L * TEMP_LOG_SLOT_BYTES),
                Math.multiplyExact(walk.firstLogPathBytes, FIRST_LOG_PATH_COPIES),
                cachedCurrent ? 0 : Math.multiplyExact(2L, walk.logPathBytes),
                cachedWork, mixed ? MIXED_SOURCE_PLAN_BYTES : 0}) {
            result = Math.addExact(result, bytes);
        }
        return result;
    }

    /** Computes a checked estimate without materializing native state or encoded string copies. */
    public static long estimate(SnapshotHint hint) {
        return retainedEstimate(analyze(hint).retainedBytes());
    }

    static long retainedEstimate(long bytes) {
        long margin = bytes / 10 + (bytes % 10 == 0 ? 0 : 1);
        return Math.addExact(bytes, margin);
    }

    private static long powerOfTwoCapacity(long count) {
        return count <= 1 ? count : Long.highestOneBit(count - 1) << 1;
    }

    static long cachedAddCapacity(int count) {
        return count == 0 ? 0 : Math.max(4L, powerOfTwoCapacity(count));
    }

    static long mapCapacity(int count) {
        if (count == 0) return 0;
        // Hash maps grow before reaching 7/8 occupancy; small maps have at least four slots.
        long required = Math.max(4L, ((long) count * 8 + 6) / 7);
        return Long.highestOneBit(required - 1) << 1;
    }

    static long metadataObjectFootprint(int entries) {
        if (entries == 0) return 0;
        // serde_json uses a BTreeMap: up to eleven entries fit in its first leaf node.
        if (entries <= 11) return SMALL_METADATA_OBJECT_BYTES;
        return Math.addExact(METADATA_OBJECT_BYTES,
            Math.multiplyExact((long) entries, NESTED_METADATA_ENTRY_BYTES));
    }

    static long utf8Length(String value) {
        // Match Java UTF-8 encoding, including '?' replacement of unpaired surrogates, without
        // allocating an encoded byte array on the admission path.
        int length = value.length();
        int index = 0;
        while (index < length && value.charAt(index) < 0x80) index++;
        long encodedBytes = length;
        for (; index < length; index++) {
            char ch = value.charAt(index);
            if (ch >= 0x80) {
                if (ch < 0x800) encodedBytes++;
                else if (Character.isHighSurrogate(ch) && index + 1 < length
                        && Character.isLowSurrogate(value.charAt(index + 1))) {
                    encodedBytes += 2;
                    index++;
                } else if (!Character.isSurrogate(ch)) encodedBytes += 2;
            }
        }
        return encodedBytes;
    }

    private static long metadataContainerFootprint(SchemaCounts summary) {
        long slots = Math.addExact(summary.nonEmptyMetadataArrays(),
            summary.metadataArrayElements());
        long result = Math.multiplyExact(summary.fieldMetadataCapacity(), METADATA_SLOT_BYTES);
        result = Math.addExact(result, summary.nestedObjectBytes());
        return Math.addExact(result, Math.multiplyExact(slots, METADATA_ARRAY_SLOT_BYTES));
    }

    private static SchemaSize sizeOf(SchemaCounts summary) {
        long encodedBytes = Math.addExact(STRING_BYTES, summary.utf8Bytes());
        long parsedBytes = encodedBytes;
        parsedBytes = Math.addExact(parsedBytes,
            Math.multiplyExact(summary.typeEntries(), SCHEMA_TYPE_BYTES));
        parsedBytes = Math.addExact(parsedBytes,
            Math.multiplyExact(summary.structs(), STRUCT_BASE_BYTES));
        parsedBytes = Math.addExact(parsedBytes,
            Math.multiplyExact(summary.structFieldCapacity(), STRUCT_FIELD_SLOT_BYTES));
        parsedBytes = Math.addExact(parsedBytes, metadataContainerFootprint(summary));
        return new SchemaSize(encodedBytes, parsedBytes);
    }

    private static SchemaCounts summarizeSchema(
            String json, SnapshotHintScanMemoryEstimator scan) {
        long utf8Bytes = utf8Length(json);
        long typeEntries = 0;
        long structs = 0;
        long structFieldCapacity = 0;
        long fieldMetadataCapacity = 0;
        long nestedObjectBytes = 0;
        long nonEmptyMetadataArrays = 0;
        long metadataArrayElements = 0;
        try (JsonParser parser = JSON.createParser(json)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IllegalArgumentException("Cannot estimate non-object schema JSON");
            }
            // Root validation consumed its start token; send it to the scan accumulator too.
            if (scan != null) scan.accept(parser, JsonToken.START_OBJECT, null);
            int depth = 1;
            int metadataDepth = -1;
            boolean metadataValue = false;
            JsonToken previous = JsonToken.START_OBJECT;
            JsonToken token;
            JsonStreamContext previousContext = parser.getParsingContext();
            while ((token = parser.nextToken()) != null) {
                if (scan != null) scan.accept(parser, token, previousContext);
                if (metadataDepth >= 0) {
                    if (token == JsonToken.END_OBJECT && depth == metadataDepth) {
                        fieldMetadataCapacity = Math.addExact(fieldMetadataCapacity,
                            mapCapacity(previousContext.getEntryCount()));
                    }
                    if (token == JsonToken.END_OBJECT && depth > metadataDepth) {
                        nestedObjectBytes = Math.addExact(nestedObjectBytes,
                            metadataObjectFootprint(previousContext.getEntryCount()));
                    }
                    if (previous == JsonToken.START_ARRAY && token != JsonToken.END_ARRAY) {
                        nonEmptyMetadataArrays = Math.incrementExact(nonEmptyMetadataArrays);
                    }
                    if (token.isScalarValue() && parser.getParsingContext().inArray()) {
                        metadataArrayElements = Math.incrementExact(metadataArrayElements);
                    } else if (token.isStructStart()
                            && parser.getParsingContext().getParent().inArray()) {
                        metadataArrayElements = Math.incrementExact(metadataArrayElements);
                    }
                }
                if (metadataDepth < 0 && token == JsonToken.END_ARRAY
                        && "fields".equals(previousContext.getParent().getCurrentName())) {
                    structs = Math.incrementExact(structs);
                    structFieldCapacity = Math.addExact(structFieldCapacity,
                        mapCapacity(previousContext.getEntryCount()));
                }
                if (token == JsonToken.FIELD_NAME) {
                    // Every field and complex type has a "type" member. Metadata with that name
                    // can only increase the allowance.
                    if ("type".equals(parser.currentName())) {
                        typeEntries = Math.incrementExact(typeEntries);
                    }
                    metadataValue = metadataDepth < 0 && "metadata".equals(parser.currentName());
                } else if (token.isStructStart()) {
                    depth++;
                    if (metadataValue && token == JsonToken.START_OBJECT) metadataDepth = depth;
                    metadataValue = false;
                } else {
                    if (token.isStructEnd()) {
                        if (depth == metadataDepth) metadataDepth = -1;
                        depth--;
                        if (depth == 0 && parser.nextToken() != null) {
                            throw new IllegalArgumentException(
                                "Cannot estimate multiple schema roots");
                        }
                    }
                    metadataValue = false;
                }
                previous = token;
                previousContext = parser.getParsingContext();
            }
        } catch (IOException error) {
            throw new IllegalArgumentException("Cannot estimate malformed schema JSON", error);
        }
        return new SchemaCounts(utf8Bytes, typeEntries, structs, structFieldCapacity,
            fieldMetadataCapacity, nestedObjectBytes,
            nonEmptyMetadataArrays, metadataArrayElements);
    }

    private static final class Walk implements CheckpointNonFileAction.Visitor<Void> {
        private long bytes;
        private long parsedSchemaBytes;
        private long checkpointSchemaBytes;
        private long cachedFilePlanningBytes;
        private long cachedFileCount;
        private long firstLogPathBytes;
        private boolean firstLogFile = true;
        private long retainedAddAdjustment;
        private long logPathBytes;
        private long maxLogPathBytes;
        private final Map<String, SchemaSize> schemaSizes = new IdentityHashMap<>();

        private void hintPayload(SnapshotHint hint) {
            add(RECORD_BYTES);
            hint.getLogFiles().forEach(file -> {
                add(LOG_FILE_BYTES);
                long pathBytes = string(file.location());
                if (firstLogFile) {
                    firstLogPathBytes = pathBytes;
                    firstLogFile = false;
                }
                logPathBytes = Math.addExact(logPathBytes, pathBytes);
                maxLogPathBytes = Math.max(maxLogPathBytes, pathBytes);
            });
            visitMetadata(hint.getMetadata());
            visitProtocol(hint.getProtocol());
            hint.getLastCheckpoint().ifPresent(this::checkpoint);
            hint.getCrc().ifPresent(this::crc);
        }

        private void add(long count) { bytes = Math.addExact(bytes, count); }

        private long string(String value) {
            long encodedBytes = utf8Length(value);
            add(STRING_BYTES);
            add(encodedBytes);
            return encodedBytes;
        }

        private void schemaString(String json) {
            SchemaSize known = knownSchemaSize(json);
            if (known == null) string(json);
            else add(known.encodedBytes());
        }

        private SchemaSize knownSchemaSize(String json) {
            SchemaSize known = schemaSizes.get(json);
            if (known != null) return known;
            // At most the table and standalone checkpoint schemas are parsed. Content equality
            // avoids parsing an independently decoded copy; do not hash every schema on lookup.
            for (Map.Entry<String, SchemaSize> entry : schemaSizes.entrySet()) {
                if (json.equals(entry.getKey())) return entry.getValue();
            }
            return null;
        }

        private SchemaSize sizeOf(String json) {
            SchemaSize known = knownSchemaSize(json);
            if (known == null) {
                known = SnapshotHintMemoryEstimator.sizeOf(summarizeSchema(json, null));
            }
            schemaSizes.put(json, known);
            return known;
        }

        private void strings(Iterable<String> values) { values.forEach(this::string); }

        private void map(Map<String, String> values) {
            values.forEach((key, value) -> {
                add(MAP_ENTRY_BYTES);
                string(key);
                string(value);
            });
        }

        @Override
        public Void visitMetadata(Metadata value) {
            add(RECORD_BYTES);
            string(value.id());
            value.name().ifPresent(this::string);
            value.description().ifPresent(this::string);
            string(value.formatProvider());
            map(value.formatOptions());
            schemaString(value.schemaString());
            strings(value.partitionColumns());
            map(value.configuration());
            return null;
        }

        @Override
        public Void visitProtocol(Snapshot.Protocol value) {
            add(RECORD_BYTES);
            strings(value.readerFeatures());
            strings(value.writerFeatures());
            return null;
        }

        @Override
        public Void visitTransaction(SetTransaction value) {
            add(RECORD_BYTES);
            string(value.appId());
            return null;
        }

        @Override
        public Void visitDomainMetadata(Snapshot.DomainMetadata value) {
            add(RECORD_BYTES);
            string(value.domain());
            string(value.configuration());
            return null;
        }

        @Override
        public Void visitCheckpointMetadata(CheckpointMetadata value) {
            add(RECORD_BYTES);
            value.getTags().ifPresent(this::map);
            return null;
        }

        private void checkpoint(LastCheckpointHint value) {
            add(RECORD_BYTES);
            value.getCheckpointSchema().ifPresent(json -> {
                SchemaSize checkpointSchema = sizeOf(json);
                parsedSchemaBytes = Math.addExact(
                    parsedSchemaBytes, checkpointSchema.parsedBytes());
                checkpointSchemaBytes = Math.addExact(
                    checkpointSchemaBytes, checkpointSchema.encodedBytes());
            });
            value.getChecksum().ifPresent(this::string);
            value.getTags().ifPresent(this::map);
            value.getV2Checkpoint().ifPresent(v2 -> {
                add(RECORD_BYTES);
                string(v2.getPath());
                v2.getSidecars().ifPresent(sidecars -> sidecars.forEach(sidecar -> {
                    add(RECORD_BYTES);
                    string(sidecar.getPath());
                    sidecar.getTags().ifPresent(this::map);
                }));
                v2.getNonFileActions().ifPresent(actions -> actions.forEach(action -> {
                    add(RECORD_BYTES);
                    action.accept(this);
                }));
            });
        }

        private void crc(Crc value) {
            add(RECORD_BYTES);
            visitMetadata(value.getMetadata());
            visitProtocol(value.getProtocol());
            value.getTxnId().ifPresent(this::string);
            value.getSetTransactionState().getTransactions().forEach(this::visitTransaction);
            value.getDomainMetadataState().getDomainMetadata().forEach(this::visitDomainMetadata);
            value.getFileStatsState().getFileSizeHistogram().ifPresent(histogram -> {
                add(RECORD_BYTES);
                add(8L * histogram.sortedBinBoundaries().size());
                add(8L * histogram.fileCounts().size());
                add(8L * histogram.totalBytes().size());
            });
            value.getDeletedRecordCountsHistogram().ifPresent(histogram ->
                add(RECORD_BYTES + 8L * histogram.getDeletedRecordCounts().length));
            value.getAllFiles().ifPresent(files -> {
                cachedFileCount = files.size();
                retainedAddAdjustment = Math.addExact(retainedAddAdjustment,
                    Math.subtractExact(Math.multiplyExact(cachedAddCapacity(files.size()),
                        RETAINED_ADD_SLOT_BYTES),
                        Math.multiplyExact((long) files.size(), ADD_RECORD_BYTES)));
                files.forEach(file -> {
                    long before = bytes;
                    file(file);
                    long planning = Math.addExact(
                        bytes - before, ADD_PLAN_RECORD_BYTES - ADD_RECORD_BYTES);
                    cachedFilePlanningBytes = Math.addExact(cachedFilePlanningBytes, planning);
                });
            });
        }

        private void file(Add value) {
            add(ADD_RECORD_BYTES);
            string(value.path());
            map(value.partitionValues());
            value.stats().ifPresent(this::string);
            value.tags().ifPresent(tags -> tags.forEach((key, tag) -> {
                add(MAP_ENTRY_BYTES);
                string(key);
                tag.ifPresent(this::string);
            }));
            value.deletionVector().ifPresent(dv -> {
                add(RECORD_BYTES);
                string(dv.pathOrInlineDv());
            });
            value.clusteringProvider().ifPresent(this::string);
        }
    }
}
