package delta.io.unified.exceptions;

/** A commit-file iterator observed a later commit in place of the expected version. */
public final class CommitVersionGapException extends RustKernelException {
    private final long expectedVersion;
    private final long observedVersion;

    /** Copies both versions and the diagnostics from the native commit-file iterator. */
    public CommitVersionGapException(
            String operation, String message, Diagnostics diagnostics,
            long expectedVersion, long observedVersion) {
        super(operation, KernelError.CommitVersionGap.discriminant(), message, diagnostics);
        this.expectedVersion = expectedVersion;
        this.observedVersion = observedVersion;
    }

    /** Returns the first expected commit version that was missing. */
    public long getExpectedVersion() {
        return expectedVersion;
    }

    /** Returns the first later commit observed, possibly beyond the requested end. */
    public long getObservedVersion() {
        return observedVersion;
    }
}
