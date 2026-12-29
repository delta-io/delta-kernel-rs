package delta.io.unified;

import java.util.Collections;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

import delta.io.unified.engine.Engine;
import delta.io.unified.commit.Committer;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructType;
import delta.io.unified.snapshot.Metadata;
import delta.io.unified.snapshot.CheckpointInfo;
import delta.io.unified.internal.ffi.SnapshotImpl;

/**
 * An immutable kernel-rs snapshot. Unless documented otherwise, native operations require the
 * originating engine to remain open.
 * See {@link #externalize()} for accessors that work after the engine closes.
 *
 * <p>Operations on an externalized snapshot use retained Java fields when possible. Native access
 * temporarily reconstructs the snapshot and releases its native owner before returning, including
 * on failure. Already-resident snapshots stay resident. Use {@link #internalize(Function)} to keep
 * a sequence resident and avoid repeated reconstruction, then {@link #externalize()} to release it.
 * Engine callbacks during hint export or reconstruction must not call methods on this snapshot
 * or wait for another thread to do so.
 *
 * <p>Use {@link #reader()} with the current caller's correlation ID for reconstruction and
 * native domain reads and scan construction. Checkpoint, timestamp, and log-stat native APIs
 * do not accept caller correlation; their readers attribute reconstruction only.
 * An empty string means no correlation; snapshot getters use an uncorrelated reader.
 */
public interface Snapshot extends AutoCloseable {
    /** Creates an uncorrelated read context without acquiring a native handle. */
    SnapshotReader reader();

    /** Loads the latest snapshot; the returned owner must be closed before its engine. */
    static Snapshot load(Engine engine, String tableUrl) {
        return SnapshotImpl.load(engine, tableUrl);
    }

    /**
     * Finds the latest commit at or before the timestamp within this snapshot's version range.
     *
     * @param timestampMillis milliseconds since the Unix epoch
     * @param commitType whether the returned version must be reconstructable
     * @return a copied commit version and timestamp
     * @throws delta.io.unified.exceptions.RustException if no qualifying commit exists
     *     or history cannot be resolved
     * @throws IllegalStateException if this snapshot or its engine is closed
     */
    CommitAt latestVersionAsOf(long timestampMillis, HistoryCommitType commitType);

    /**
     * Finds the first commit at or after the timestamp within this snapshot's version range.
     *
     * @param timestampMillis milliseconds since the Unix epoch
     * @param commitType whether the returned version must be reconstructable
     * @return a copied commit version and timestamp
     * @throws delta.io.unified.exceptions.RustException if no qualifying commit exists
     *     or history cannot be resolved
     * @throws IllegalStateException if this snapshot or its engine is closed
     */
    CommitAt firstVersionAfter(long timestampMillis, HistoryCommitType commitType);

    long version();
    /**
     * Returns the selected checkpoint's V1 or V2 specification, or empty if none was selected.
     * Known types return without I/O. Otherwise checkpoint discovery resolves the type
     * through the engine and shares successful results with checkpoint metadata and scans.
     * Failed discovery can be retried. An open engine is required unless externalization
     * captured the answer. Adaptive-metadata tables are unsupported.
     *
     * @throws delta.io.unified.exceptions.RustException if checkpoint discovery fails or the
     *     table uses adaptive metadata
     * @throws IllegalStateException if this snapshot is closed, or native access needs a
     *     closed engine
     */
    default Optional<SelectedCheckpointType> checkpointType() { return reader().checkpointType(); }
    String tableRoot();
    default long timestamp() { return reader().timestamp(); }

    StructType schema();
    default ScanBuilder scanBuilder() { return reader().scanBuilder(); }

    /**
     * Creates an update transaction builder retaining a native snapshot at this version.
     * Reconstruction uses the supplied engine, so the originating engine may already be closed.
     *
     * @param engine caller-owned engine that must remain open through transaction use
     * @param engineInfo connector information; immutable after construction
     * @param operation operation recorded in commit information; immutable after construction
     * @param dataChange whether the transaction changes logical table contents
     * @return an owned builder; closing this snapshot does not close the builder
     * @throws IllegalStateException if this snapshot or the supplied engine is closed
     */
    UpdateTableTransactionBuilder transactionBuilder(
            Engine engine, String engineInfo, String operation, boolean dataChange);
    /**
     * Publishes retained staged commits through a catalog committer and returns an independently
     * owned snapshot reflecting publication. This snapshot stays open and unchanged. The committer
     * is consumed on native success or failure; its callback is retained through the operation.
     *
     * @throws delta.io.unified.exceptions.RustException if publication fails
     * @throws IllegalStateException if this snapshot, its engine, or the committer is unavailable
     */
    Snapshot publish(Committer committer);

    Metadata metadata();
    Protocol protocol();
    Optional<FileStats> fileStats();

    /**
     * Resolves the selected checkpoint, or returns empty when none is selected.
     * The first access may read metadata and a Parquet footer; successful resolution is cached
     * while the native snapshot remains resident. Failures can be retried.
     *
     * @return copied checkpoint values that remain valid after this snapshot closes
     * @throws delta.io.unified.exceptions.RustException if checkpoint resolution fails
     * @throws IllegalStateException if this snapshot or its engine is closed
     */
    default Optional<CheckpointInfo> checkpointInfo() { return reader().checkpointInfo(); }

    /**
     * Returns statistics for this snapshot's original commit files after the checkpoint.
     * Includes published and staged commits. Excludes checkpoints, sidecars, CRCs, and
     * timestamp-only commits.
     *
     * <p>Excludes compactions even when scans use them in place of the commits they cover.
     *
     * <p>Values preserve native unsigned 64-bit patterns; use {@link Long#toUnsignedString(long)}
     * to format values above {@link Long#MAX_VALUE}.
     *
     * @return original commit count and byte total; both are zero for checkpoint-only replay
     * @throws delta.io.unified.exceptions.RustKernelException if original commit metadata is
     *     incomplete or the byte total overflows u64
     * @throws IllegalStateException if this snapshot is closed, or reconstruction needs a
     *     closed engine
     */
    default LogSegmentStats logSegmentStats() { return reader().logSegmentStats(); }

    /**
     * Copies this snapshot's retained log segment. Externalized snapshots retain the copied
     * segment directly and require no I/O or open engine.
     * The returned files and publication information
     * remain valid after this snapshot closes.
     *
     * @return the retained segment
     * @throws IllegalStateException if this snapshot is closed, or reconstruction needs a
     *     closed engine
     */
    LogSegment logSegment();

    Optional<FileSizeHistogram> fileSizeHistogram();
    /**
     * When externalized, reads authoritative retained watermark state; see class docs.
     */
    default OptionalLong rowTrackingHighWaterMark() { return reader().rowTrackingHighWaterMark(); }

    Optional<String> domainMetadata(String domain);
    default Map<String, DomainMetadata> domainMetadata() {
        return reader().domainMetadata();
    }

    default Optional<List<ClusteringColumn>> clusteringColumns() {
        return reader().clusteringColumns();
    }

    /**
     * When externalized, reads authoritative retained transactions; see class docs.
     * Applies current-time transaction retention on every read.
     */
    Optional<Long> transactionVersion(String applicationId);
    boolean isClosed();

    /**
     * Attempts to release this snapshot's Rust owner, retaining Java snapshot fields without I/O.
     * Does not wait for an operation already using this wrapper. A skipped attempt leaves
     * native residency unchanged. Independently owned Scans, builders, and Snapshot wrappers
     * remain usable and retain the Rust Snapshot until their last native owner closes.
     *
     * <p>After externalization, {@link #version()}, {@link #tableRoot()}, {@link #protocol()},
     * {@link #metadata()}, {@link #fileStats()}, {@link #fileSizeHistogram()} and
     * {@link #toSnapshotHint()} read retained state and work after the engine closes.
     * Checkpoint-type, schema, log-segment, timestamp, domain, clustering, row-tracking, and
     * transaction accessors also read captured fields when authoritative. Missing optional state
     * remains unknown and reconstructs only when requested. Transactions with a configured
     * retention duration use native lookup to evaluate expiration on every read. Native-backed
     * access temporarily reconstructs and releases native state under the lifecycle lock.
     * Fallback results are not retained, including checkpoint types resolved after
     * externalization.
     *
     * <p>A Java reference to this wrapper does not register active use. Connectors must
     * coordinate users that need native residency across multiple operations, or use
     * {@link #internalize(Function)} to protect a sequence of operations. Previously returned
     * values and independently retained child objects remain valid.
     *
     * <p>Export failures propagate and leave native ownership intact. Even a successful
     * transition need not reclaim child objects retained independently by other callers.
     * Metric-consumer failures do not change a completed transition or its result.
     *
     * @return true if externalized, including when already externalized, or false if busy
     * @throws IllegalStateException if this snapshot is closed, or export needs a closed engine
     */
    default boolean externalize() { return externalize(""); }

    /** Like {@link #externalize()}, with caller correlation on native events. */
    boolean externalize(String correlationId);

    /**
     * Reconstructs the captured version using the originating engine and retains its native owner.
     * Does nothing if already resident. Does not load a newer version or refresh the snapshot.
     * Releases retained Java fields only after successful reconstruction. Failure leaves them
     * available for access and retry. Ordinary native access reconstructs temporarily when needed;
     * this explicit method keeps native state until externalization or close.
     * Metric-consumer failures do not change a completed transition or its result.
     *
     * @throws IllegalStateException if this snapshot is closed, or reconstruction needs a closed
     *     originating engine
     */
    void internalize();

    /**
     * Restores native residency if needed, then runs the operation before residency can change.
     * The operation runs synchronously on the calling thread and receives this snapshot.
     * Concurrent externalization attempts return false until the operation returns or throws.
     * This method leaves the snapshot resident, including when the operation throws.
     *
     * <p>A returned Scan or builder retains its own native owner. Other returned values do not
     * reserve residency for later snapshot calls. For example:
     * <pre>{@code
     * try (ScanBuilder builder = snapshot.internalize(Snapshot::scanBuilder)) {
     *     // The builder retains the native Snapshot after the callback returns.
     * }
     * }</pre>
     *
     * <p>The operation may call snapshot methods, but must not close this snapshot or wait for
     * another thread to complete a blocking operation on it.
     *
     * @param operation operation to run after successful internalization
     * @param <R> operation result type
     * @return the operation's result
     * @throws NullPointerException if operation is null
     * @throws IllegalStateException if this snapshot is closed, or reconstruction needs a closed
     *     originating engine
     */
    <R> R internalize(Function<Snapshot, R> operation);

    /**
     * Exports Java-owned snapshot inputs, including the original schema JSON.
     * For an externalized snapshot, assembles the hint from retained Java fields without
     * requiring an open engine.
     * Otherwise, performs a native export using the originating engine.
     */
    SnapshotHint toSnapshotHint();

    @Override
    void close();

    /**
     * A protocol whose immutable feature sets preserve the supplied iteration order.
     *
     * @param minReaderVersion minimum reader protocol version
     * @param minWriterVersion minimum writer protocol version
     * @param readerFeatures reader features, copied in iteration order
     * @param writerFeatures writer features, copied in iteration order
     */
    record Protocol(int minReaderVersion, int minWriterVersion,
            Set<String> readerFeatures, Set<String> writerFeatures) {
        /**
         * Constructs a protocol with defensive copies of its feature sets.
         *
         * @throws NullPointerException if a feature set or one of its elements is null
         */
        public Protocol {
            readerFeatures = copyFeatures(readerFeatures);
            writerFeatures = copyFeatures(writerFeatures);
        }

        private static Set<String> copyFeatures(Set<String> features) {
            Set<String> copy = new LinkedHashSet<>();
            for (String feature : features) {
                copy.add(Objects.requireNonNull(feature));
            }
            return Collections.unmodifiableSet(copy);
        }
    }

    record FileStats(long numFiles, long tableSizeBytes) {}

    /**
     * Result of {@link #logSegmentStats()}.
     *
     * @param numCommitFiles original commit-file count
     * @param totalCommitFileBytes sum of original commit-file sizes in bytes
     */
    record LogSegmentStats(long numCommitFiles, long totalCommitFileBytes) {}

    record FileSizeHistogram(List<Long> sortedBinBoundaries,
            List<Long> fileCounts, List<Long> totalBytes) {
        public FileSizeHistogram {
            sortedBinBoundaries = List.copyOf(sortedBinBoundaries);
            fileCounts = List.copyOf(fileCounts);
            totalBytes = List.copyOf(totalBytes);
        }

        /** Copies bin boundaries and totals from native arrays. Boundaries and totals use bytes. */
        public static FileSizeHistogram fromArrays(long[] boundaries, long[] counts, long[] bytes) {
            return new FileSizeHistogram(Arrays.stream(boundaries).boxed().toList(),
                Arrays.stream(counts).boxed().toList(), Arrays.stream(bytes).boxed().toList());
        }

        /** Returns a copy of the bin lower bounds in bytes. */
        public long[] sortedBinBoundariesArray() { return toArray(sortedBinBoundaries); }
        /** Returns a copy of the file counts. */
        public long[] fileCountsArray() { return toArray(fileCounts); }
        /** Returns a copy of the total bytes in each bin. */
        public long[] totalBytesArray() { return toArray(totalBytes); }

        private static long[] toArray(List<Long> values) {
            return values.stream().mapToLong(Long::longValue).toArray();
        }
    }

    record DomainMetadata(String domain, String configuration, boolean removed) {}

    record ClusteringColumn(List<String> physicalName, List<String> logicalName,
            DataType dataType) {
        public ClusteringColumn {
            physicalName = List.copyOf(physicalName);
            logicalName = List.copyOf(logicalName);
        }
    }
}
