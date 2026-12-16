package delta.io.unified.internal.ffi;

import delta.io.unified.FileMeta;
import delta.io.unified.LogSegment;
import delta.io.unified.PublicationWatermark;
import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotHint;
import delta.io.unified.SnapshotHintFreshness;
import delta.io.unified.SelectedCheckpointType;
import delta.io.unified.schema.StructType;
import delta.io.unified.snapshot.Crc;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.Metadata;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Java-owned snapshot fields, captured without loading missing native state. */
final class SnapshotState {
    final long version;
    final SnapshotHintFreshness freshness;
    final List<FileMeta> logFiles;
    final Snapshot.Protocol protocol;
    final Metadata metadata;
    final Optional<LastCheckpointHint> lastCheckpoint;
    final Optional<Crc> crc;
    final PublicationWatermark publicationWatermark;
    final Optional<SelectedCheckpointType> checkpointType;
    final Optional<StructType> schema;
    final LogSegment logSegment;
    final Optional<Snapshot.LogSegmentStats> logSegmentStats;
    final Optional<Long> timestamp;
    final Optional<OptionalLong> rowTrackingHighWaterMark;
    final Optional<Optional<List<Snapshot.ClusteringColumn>>> clusteringColumns;
    final Optional<Crc.DomainMetadataState> domainMetadata;
    final Optional<Map<String, Snapshot.DomainMetadata>> publicDomains;
    final Optional<Crc.SetTransactionState> transactions;
    final Optional<Snapshot.FileStats> fileStats;
    final Optional<Snapshot.FileSizeHistogram> fileSizeHistogram;

    SnapshotState(SnapshotHint exported, Optional<StructType> schema, LogSegment logSegment,
            Optional<Snapshot.LogSegmentStats> logSegmentStats, Optional<Long> timestamp,
            Optional<OptionalLong> rowTrackingHighWaterMark,
            Optional<Optional<List<Snapshot.ClusteringColumn>>> clusteringColumns) {
        // Copy the exported fields; the temporary transport object is not retained.
        version = exported.getVersion();
        freshness = exported.getFreshness();
        logFiles = exported.getLogFiles();
        protocol = exported.getProtocol();
        metadata = exported.getMetadata();
        lastCheckpoint = exported.getLastCheckpoint();
        crc = exported.getCrc();
        publicationWatermark = exported.getPublicationWatermark();
        checkpointType = exported.getCheckpointType();
        this.schema = schema;
        this.logSegment = logSegment;
        this.logSegmentStats = logSegmentStats;
        this.timestamp = timestamp;
        this.rowTrackingHighWaterMark = rowTrackingHighWaterMark;
        this.clusteringColumns = clusteringColumns;
        var currentCrc = crc.filter(value -> value.getVersion() == version);
        domainMetadata = currentCrc.map(Crc::getDomainMetadataState);
        publicDomains = domainMetadata.flatMap(SnapshotState::publicDomains);
        transactions = currentCrc.map(Crc::getSetTransactionState);
        var stats = currentCrc.map(Crc::getFileStatsState)
            .filter(value -> value.getKind() == Crc.FileStatsStateKind.COMPLETE);
        fileStats = stats.map(value -> new Snapshot.FileStats(
            value.getNumFiles(), value.getTableSizeBytes()));
        fileSizeHistogram = stats.flatMap(Crc.FileStatsState::getFileSizeHistogram);
    }

    /** The outer value is present when a captured type or no selected checkpoint answers it. */
    Optional<Optional<SelectedCheckpointType>> knownCheckpointType() {
        return checkpointType.isPresent() || logSegment.checkpointVersion().isEmpty()
            ? Optional.of(checkpointType) : Optional.empty();
    }

    /** An empty outer optional means the native snapshot must answer. */
    Optional<Optional<String>> domainConfiguration(String domain) {
        if (domain.startsWith("delta.") || domainMetadata.isEmpty()) return Optional.empty();
        var state = domainMetadata.get();
        for (var value : state.getDomainMetadata()) {
            if (!value.domain().equals(domain)) continue;
            return value.removed() ? Optional.empty()
                : Optional.of(Optional.of(value.configuration()));
        }
        return state.getKind() == Crc.CollectionStateKind.COMPLETE
            ? Optional.of(Optional.empty()) : Optional.empty();
    }

    /** Retention-aware lookups stay native; never retain an evaluated expiration result. */
    Optional<Optional<Long>> transactionVersion(String applicationId) {
        if (metadata.configuration().containsKey("delta.setTransactionRetentionDuration")
                || transactions.isEmpty()) return Optional.empty();
        var state = transactions.get();
        for (var value : state.getTransactions()) {
            if (value.appId().equals(applicationId)) {
                return Optional.of(Optional.of(value.version()));
            }
        }
        return state.getKind() == Crc.CollectionStateKind.COMPLETE
            ? Optional.of(Optional.empty()) : Optional.empty();
    }

    static boolean canResolveDomain(SnapshotHint exported, String domain) {
        return exported.getCrc().filter(value -> value.getVersion() == exported.getVersion())
            .map(Crc::getDomainMetadataState).map(state ->
                state.getKind() == Crc.CollectionStateKind.COMPLETE
                    || state.getDomainMetadata().stream().anyMatch(value ->
                        value.domain().equals(domain))).orElse(false);
    }

    private static Optional<Map<String, Snapshot.DomainMetadata>> publicDomains(
            Crc.DomainMetadataState state) {
        if (state.getKind() != Crc.CollectionStateKind.COMPLETE) return Optional.empty();
        Map<String, Snapshot.DomainMetadata> result = new LinkedHashMap<>();
        for (var value : state.getDomainMetadata()) {
            if (value.removed()) return Optional.empty();
            if (!value.domain().startsWith("delta.")) result.put(value.domain(), value);
        }
        return Optional.of(Collections.unmodifiableMap(result));
    }
}
