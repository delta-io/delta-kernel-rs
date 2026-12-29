package delta.io.unified.internal.ffi;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single-shot lifecycle flag for FFI handles whose ownership transfers to the
 * native side on a terminal operation (build, commit, free, etc.).
 *
 * <p>{@link #markConsumed} is a CAS, so it composes with concurrent {@code close()}
 * / {@code build()}; {@link #requireNotConsumed} is a fail-fast guard, not a
 * mutual-exclusion primitive.
 */
public final class ConsumedFlag {

    private final AtomicBoolean consumed = new AtomicBoolean(false);
    private final String ownerName;

    /** @param ownerName subject of {@link IllegalStateException} messages, e.g. {@code "ScanBuilder"}. */
    public ConsumedFlag(String ownerName) {
        this.ownerName = ownerName;
    }

    /** Flip the flag. Returns {@code true} iff this caller did the flipping. */
    public boolean markConsumed() {
        return consumed.compareAndSet(false, true);
    }

    public boolean isConsumed() {
        return consumed.get();
    }

    /**
     * @throws IllegalStateException if already consumed; message includes
     *     {@code ownerName} and {@code methodName}.
     */
    public void requireNotConsumed(String methodName) {
        if (consumed.get()) {
            throw new IllegalStateException(
                ownerName + "." + methodName + "() called after build() or close()");
        }
    }
}
