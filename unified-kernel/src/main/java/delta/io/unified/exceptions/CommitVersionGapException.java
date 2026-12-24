package delta.io.unified.exceptions;

/** A later commit file proves that one or more earlier versions are missing. */
public final class CommitVersionGapException extends RustKernelException {
    private final long expectedVersion;
    private final long observedVersion;

    /** Copies both versions and the diagnostics from native commit-file validation. */
    public CommitVersionGapException(
            String operation, String message, Diagnostics diagnostics,
            long expectedVersion, long observedVersion) {
        super(operation, KernelError.CommitVersionGap.discriminant(), message, diagnostics);
        this.expectedVersion = expectedVersion;
        this.observedVersion = observedVersion;
    }

    /**
     * Returns the first expected commit version that was missing.
     * The value preserves the unsigned 64-bit bit pattern. Use {@link Long#toUnsignedString(long)}
     * for display and {@link Long#compareUnsigned(long, long)} for comparisons.
     */
    public long getExpectedVersion() {
        return expectedVersion;
    }

    /**
     * Returns the first later commit observed, possibly beyond the requested end.
     * The value preserves the unsigned 64-bit bit pattern. Use {@link Long#toUnsignedString(long)}
     * for display and {@link Long#compareUnsigned(long, long)} for comparisons.
     */
    public long getObservedVersion() {
        return observedVersion;
    }
}
