package delta.io.unified;

import delta.io.unified.snapshot.CheckpointInfo;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Immutable caller context for reads on a shared snapshot. Creating or configuring a reader
 * performs no native work and retains no native handle. Reads use the snapshot's lifecycle lock
 * and may temporarily reconstruct native state. Closing the snapshot invalidates its readers.
 */
public interface SnapshotReader {
    /** Returns a reader for this caller; an empty ID clears correlation on the returned reader. */
    SnapshotReader withCorrelationId(String correlationId);

    /** Returns the commit timestamp, attributing any reconstruction to this reader's caller. */
    long timestamp();

    /** Creates an independently owned scan builder inheriting this reader's correlation ID. */
    ScanBuilder scanBuilder();

    /** Resolves the selected checkpoint; see {@link Snapshot#checkpointInfo()}. */
    Optional<CheckpointInfo> checkpointInfo();

    /** Resolves the selected checkpoint type; see {@link Snapshot#checkpointType()}. */
    Optional<SelectedCheckpointType> checkpointType();

    /** Returns original commit-file statistics; see {@link Snapshot#logSegmentStats()}. */
    Snapshot.LogSegmentStats logSegmentStats();

    /** Returns the row-tracking watermark, attributing native domain reads to this caller. */
    OptionalLong rowTrackingHighWaterMark();

    /** Returns active user-controlled domain metadata, attributing native reads to this caller. */
    Map<String, Snapshot.DomainMetadata> domainMetadata();

    /** Returns clustering descriptors, attributing native domain reads to this caller. */
    Optional<List<Snapshot.ClusteringColumn>> clusteringColumns();
}
