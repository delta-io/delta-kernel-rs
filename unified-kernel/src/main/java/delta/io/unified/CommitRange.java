package delta.io.unified;

import java.util.Set;

/** A kernel-rs commit range. Returned commits have independent ownership. */
public interface CommitRange extends AutoCloseable {
    enum DeltaAction {
        ADD(0), REMOVE(1), METADATA(2), PROTOCOL(3), COMMIT_INFO(4), CDC(5),
        DOMAIN_METADATA(6), SET_TRANSACTION(7);

        private final int code;
        DeltaAction(int code) { this.code = code; }
        public int code() { return code; }
    }

    /** Open a lazy iterator over the commit JSON files in ascending version order. */
    CloseableIterator<CommitFileStatus> commitFiles();

    CloseableIterator<CommitActions> commits(Set<DeltaAction> actions);

    /**
     * Open a lazy iterator over this range's commits in ascending version order, using
     * {@code startingSnapshot}'s protocol and metadata as the validation starting point.
     *
     * <p>The snapshot must belong to this range's table and its version must equal the range's
     * start version. It is borrowed only for this call: the returned iterator stays valid after
     * the snapshot or this range is closed, and the caller still owns and must close the
     * snapshot. An externalized snapshot is reconstructed for the call and released again.
     *
     * @throws IllegalArgumentException if {@code actions} is empty or {@code startingSnapshot}
     *     is not a Unified Kernel snapshot
     * @throws IllegalStateException if {@code startingSnapshot} is closed
     * @throws delta.io.unified.exceptions.RustKernelException with kind {@code CommitRangeError}
     *     if the snapshot does not match this range or this range was built without commit range
     *     validation
     */
    CloseableIterator<CommitActions> commits(Snapshot startingSnapshot, Set<DeltaAction> actions);

    @Override void close();
}
