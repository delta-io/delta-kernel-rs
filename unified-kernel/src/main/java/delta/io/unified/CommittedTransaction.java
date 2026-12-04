package delta.io.unified;

import java.util.Optional;

/**
 * The owned result of a successful commit. Close it independently of the transaction.
 * Snapshots obtained from this result remain usable after it is closed.
 */
public interface CommittedTransaction extends AutoCloseable {
    /** Returns the version written by this commit. */
    long version();

    /**
     * Returns a new, independently owned snapshot handle when the kernel provides one.
     * Each call creates a separate owner that the caller must close. An empty result means
     * the kernel could not construct a snapshot during commit; the commit still succeeded.
     * The engine used for the transaction must remain open while using the snapshot.
     */
    Optional<Snapshot> getPostCommitSnapshot();

    /** Releases this commit result without closing previously returned snapshots. */
    @Override void close();
}
