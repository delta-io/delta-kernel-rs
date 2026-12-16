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
    @Override void close();
}
