package delta.io.unified;

import java.util.List;

import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.SnapshotBuilderImpl;

/**
 * Constructs a snapshot from a table URL or an existing snapshot. The builder is single use;
 * close it when abandoned. Its caller-owned engine must remain open through build and subsequent
 * native snapshot operations. Configuration is copied and is no longer needed after each call.
 */
public interface SnapshotBuilder extends AutoCloseable {
    /** Creates an owned builder for an encoded table-root URL, selecting the latest version. */
    static SnapshotBuilder forTable(Engine engine, String tableUrl) {
        return SnapshotBuilderImpl.create(engine, tableUrl);
    }

    /**
     * Creates an owned builder seeded from a snapshot, which may close after this call.
     * Builds cannot target versions older than the seed. Reconstruction uses the supplied engine.
     */
    static SnapshotBuilder fromSnapshot(Engine engine, Snapshot snapshot) {
        return SnapshotBuilderImpl.fromSnapshot(engine, snapshot);
    }

    /**
     * Copies an opaque correlation ID into snapshot metrics. Replaces a previous ID; an empty
     * string clears it. The ID is not retained in snapshot hints or inherited by later scans.
     *
     * @throws NullPointerException if the ID is null; the builder remains usable
     */
    SnapshotBuilder withCorrelationId(String correlationId);

    /** Selects an exact non-negative version; a supplied hint must match this version. */
    SnapshotBuilder atVersion(long version);

    /**
     * Controls replay of stale CRCs; the default is disabled. A non-disabled mode and an explicit
     * snapshot hint are mutually exclusive; kernel-rs rejects that combination at build.
     */
    SnapshotBuilder withIncrementalCrcReplay(IncrementalReplay mode);

    /**
     * Builds at this non-negative catalog-ratified version unless an earlier exact version is
     * selected. The bound applies even when the resulting snapshot is not catalog-managed.
     */
    SnapshotBuilder withMaxCatalogVersion(long version);

    /**
     * Supplies encoded log-file URLs; kernel-rs validates and copies the file metadata.
     * A catalog response may mix published commits under {@code _delta_log/} and staged commits
     * under {@code _delta_log/_staged_commits/}. Preserve each returned URL rather than rewriting
     * published paths as staged paths. Entries must be ascending and contiguous without duplicates.
     * Staged commits must be catalog-ratified and require {@link #withMaxCatalogVersion(long)}.
     */
    SnapshotBuilder withLogTail(List<FileMeta> files);

    /**
     * Supplies a complete replay hint. A builder seeded from a snapshot rejects a separate hint.
     *
     * <p>The replay cover may use log compactions without the original commits. Metadata getters
     * that need omitted commits and cannot use retained state throw
     * {@link delta.io.unified.exceptions.RustKernelException} with kind
     * {@link delta.io.unified.exceptions.KernelError#OriginalCommitsUnavailable}.
     * To rediscover original commits still present in storage, build a fresh snapshot without a hint.
     */
    SnapshotBuilder withSnapshotHint(SnapshotHint hint);

    /**
     * Consumes the builder and returns an independently owned snapshot.
     * A hinted build uses the hint's version unless an exact matching version was selected.
     * Otherwise the catalog cap, or the latest listed version, is selected.
     *
     * @throws delta.io.unified.exceptions.RustException if native validation or replay fails;
     *     the builder is consumed on native failure
     * @throws IllegalStateException if the builder is closed or consumed, or its engine is closed
     */
    Snapshot build();

    /** Releases an unconsumed builder; safe after build and on repeated calls. */
    @Override void close();
}
