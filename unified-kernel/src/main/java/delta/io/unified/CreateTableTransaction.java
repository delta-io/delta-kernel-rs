package delta.io.unified;

import java.util.Map;

/** Metadata-only kernel create-table transaction. A commit consumes the transaction. */
public interface CreateTableTransaction extends AutoCloseable {
    /**
     * Replaces the operation metrics in CommitInfo, copying the map before returning.
     * Null values are preserved; an empty map writes an empty metrics object.
     * A native failure consumes the transaction, which cannot be reused.
     *
     * @param metrics stringified values with non-null metric names
     * @throws NullPointerException if the map or a metric name is null
     */
    void withOperationMetrics(Map<String, String> metrics);

    void withDomainMetadataAdded(String domain, String configuration);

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
