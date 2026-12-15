package delta.io.unified;

import java.util.Map;

/** Kernel update transaction. Committing consumes it even when the kernel returns an error. */
public interface Transaction extends AutoCloseable {
    /**
     * Replaces the operation metrics in CommitInfo, copying the map before returning.
     * Null values are preserved; an empty map writes an empty metrics object.
     * A native failure consumes the transaction, which cannot be reused.
     *
     * @param metrics stringified values with non-null metric names
     * @throws NullPointerException if the map or a metric name is null
     */
    void withOperationMetrics(Map<String, String> metrics);

    /**
     * Stages an existing root manifest for an adaptive-metadata table. The path is an absolute
     * encoded URL; lastModified is in milliseconds since the epoch and size is in bytes.
     * The kernel consumes the transaction on native failure, so it cannot be retried.
     */
    void withRootManifestFile(String path, long lastModified, long size);

    void withDomainMetadataAdded(String domain, String configuration);
    void withDomainMetadataRemoved(String domain);
    void withRowTrackingHighWaterMark(long highWaterMark);
    Map<String, ColumnDefault> topLevelColumnDefaults();
    void ackColumnDefaults();
    void addFiles(EngineData data);
    void removeFiles(EngineData data, boolean[] selection);
    void updateDeletionVectors(Map<String, DeletionVectorDescriptor> updates, Scan scan);

    /** Commits and returns only the version, releasing the native commit result. */
    default long commit() {
        try (CommittedTransaction result = commitWithResult()) {
            return result.version();
        }
    }

    /** Commits and transfers the result to the caller, who must close it. */
    CommittedTransaction commitWithResult();
    @Override void close();
}
