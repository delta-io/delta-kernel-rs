package delta.io.unified;

/** Selects the retained history available to a query. */
public enum HistoryCommitType {
    /** Any published commit, including versions that cannot be reconstructed. */
    PUBLISHED,
    /** Only versions whose table state can be fully reconstructed. */
    RECREATABLE
}
