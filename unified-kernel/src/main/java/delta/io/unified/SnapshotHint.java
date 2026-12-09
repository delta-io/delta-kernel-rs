package delta.io.unified;

import delta.io.unified.snapshot.Metadata;
import delta.io.unified.internal.SnapshotHintMemoryEstimator;
import delta.io.unified.Snapshot.Protocol;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.Crc;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static delta.io.unified.internal.ValueChecks.immutableList;
import static delta.io.unified.internal.ValueChecks.nonNullOptional;

/**
 * Immutable inputs for one snapshot version, exported by {@link Snapshot#toSnapshotHint()}.
 * These values can be supplied to a snapshot builder without retaining the source snapshot.
 *
 * <p>Hints exported from a native snapshot always capture an explicit publication state. Preserve
 * that state when rebuilding: retained paths may omit published commits or still identify their
 * staged locations after publication, so inferring again can lose the observed watermark.
 */
public final class SnapshotHint {
    private final long version;
    private final SnapshotHintFreshness freshness;
    private final List<FileMeta> logFiles;
    private final Protocol protocol;
    private final Metadata metadata;
    private final Optional<LastCheckpointHint> lastCheckpoint;
    private final Optional<Crc> crc;
    private final PublicationWatermark publicationWatermark;
    private final Optional<SelectedCheckpointType> checkpointType;

    /**
     * Creates a complete advisory hint for one snapshot version.
     *
     * <p>The publication watermark is inferred from the supplied log paths. Use the explicit
     * watermark constructor when the captured state includes publication information that cannot
     * be recovered from those paths.
     *
     * @param version version described by every hint component; must be nonnegative
     * @param freshness whether this version was latest at the connector's validated capture time;
     *     this claim is trusted and is not a liveness guarantee
     * @param logFiles encoded log-file statuses that form the hinted log segment and belong to the
     *     table described by this hint
     * @param protocol protocol at {@code version}
     * @param metadata metadata at {@code version}
     * @param lastCheckpoint last-checkpoint state, or empty when none was captured
     * @param crc CRC state at {@code version}, or empty when none was captured
     * @throws IllegalArgumentException if the version is negative or freshness is unrecognized
     * @throws NullPointerException if a required value, optional, or collection element is null
     */
    public SnapshotHint(
            long version,
            SnapshotHintFreshness freshness,
            List<FileMeta> logFiles,
            Protocol protocol,
            Metadata metadata,
            Optional<LastCheckpointHint> lastCheckpoint,
            Optional<Crc> crc) {
        this(version, freshness, logFiles, protocol, metadata, lastCheckpoint, crc,
            PublicationWatermark.inferFromLogPaths());
    }

    /**
     * Creates a hint with a publication policy or an explicitly captured publication watermark.
     *
     * @param version version described by the hint
     * @param freshness whether the version was latest at capture time
     * @param logFiles retained log-file statuses for the hinted table
     * @param protocol protocol at {@code version}
     * @param metadata metadata at {@code version}
     * @param lastCheckpoint matching checkpoint state, if captured
     * @param crc CRC state at {@code version}, if captured
     * @param publicationWatermark inference policy or observed publication state
     * @throws IllegalArgumentException if the version is negative or freshness is unrecognized
     * @throws NullPointerException if a required argument or collection element is null
     */
    public SnapshotHint(
            long version,
            SnapshotHintFreshness freshness,
            List<FileMeta> logFiles,
            Protocol protocol,
            Metadata metadata,
            Optional<LastCheckpointHint> lastCheckpoint,
            Optional<Crc> crc,
            PublicationWatermark publicationWatermark) {
        this(version, freshness, logFiles, protocol, metadata, lastCheckpoint, crc,
            publicationWatermark, Optional.empty());
    }

    private SnapshotHint(
            long version, SnapshotHintFreshness freshness, List<FileMeta> logFiles,
            Protocol protocol, Metadata metadata, Optional<LastCheckpointHint> lastCheckpoint,
            Optional<Crc> crc, PublicationWatermark publicationWatermark,
            Optional<SelectedCheckpointType> checkpointType) {
        if (version < 0) {
            throw new IllegalArgumentException(
                "SnapshotHint requires version >= 0, got " + version);
        }
        this.version = version;
        this.freshness = Objects.requireNonNull(freshness, "freshness");
        if (freshness == SnapshotHintFreshness.UNRECOGNIZED) {
            throw new IllegalArgumentException("SnapshotHint requires a recognized freshness");
        }
        this.logFiles = immutableList(logFiles, "logFiles");
        this.protocol = Objects.requireNonNull(protocol, "protocol");
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.lastCheckpoint = nonNullOptional(lastCheckpoint, "lastCheckpoint");
        this.crc = nonNullOptional(crc, "crc");
        this.publicationWatermark =
            Objects.requireNonNull(publicationWatermark, "publicationWatermark");
        this.checkpointType = nonNullOptional(checkpointType, "checkpointType");
        if (checkpointType.orElse(null) == SelectedCheckpointType.UNRECOGNIZED) {
            throw new IllegalArgumentException(
                "SnapshotHint requires a recognized checkpoint type");
        }
    }

    /**
     * Returns a copy carrying the checkpoint type observed by this hint's source. Kernel uses
     * it when naming and protocol rules leave the type unknown, until discovery reads the contents.
     * It does not affect checkpoint selection or replay. Empty leaves the type unknown.
     */
    public SnapshotHint withCheckpointType(Optional<SelectedCheckpointType> checkpointType) {
        return new SnapshotHint(version, freshness, logFiles, protocol, metadata, lastCheckpoint,
            crc, publicationWatermark, checkpointType);
    }

    /** Returns the retained checkpoint type, or empty when it is unknown. */
    public Optional<SelectedCheckpointType> getCheckpointType() { return checkpointType; }

    /**
     * Estimates bytes retained by a native Snapshot constructed from this hint.
     *
     * <p>Reads the typed hint and streams schema JSON to count fields and metadata items. It
     * performs no I/O, native allocation, Snapshot construction or schema-tree materialization.
     * The result is an empirical allowance, not an allocation limit or an RSS measurement.
     * Temporary construction, Scan allocations, and caches populated by later operations
     * require a separate allowance.
     *
     * @return estimated retained native bytes, including the hinted CRC and checkpoint state
     * @throws IllegalArgumentException if schema JSON cannot be read
     * @throws ArithmeticException if the estimate exceeds the signed byte range
     */
    public long estimateNativeMemory() {
        return SnapshotHintMemoryEstimator.estimate(this);
    }

    /** @return the snapshot version described by every hint component */
    public long getVersion() { return version; }

    /** Returns the latest-version claim recorded at capture time. */
    public SnapshotHintFreshness getFreshness() { return freshness; }

    /** @return the immutable encoded log-file statuses forming the hinted log segment */
    public List<FileMeta> getLogFiles() { return logFiles; }

    /** @return the protocol at the hinted version */
    public Protocol getProtocol() { return protocol; }

    /** @return the metadata at the hinted version */
    public Metadata getMetadata() { return metadata; }

    /** @return captured last-checkpoint state, if present */
    public Optional<LastCheckpointHint> getLastCheckpoint() { return lastCheckpoint; }

    /** @return captured CRC state, if present */
    public Optional<Crc> getCrc() { return crc; }

    /** @return the publication policy or explicitly captured publication state */
    public PublicationWatermark getPublicationWatermark() { return publicationWatermark; }

}
