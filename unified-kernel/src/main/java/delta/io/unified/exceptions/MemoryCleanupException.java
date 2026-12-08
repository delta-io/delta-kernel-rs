package delta.io.unified.exceptions;

/**
 * Thrown when the GC fails to free native memory segments (e.g. DefaultEngine).
 *
 * <p>Intentionally does not extend {@code KernelException}: cleanup failures
 * are infrastructure errors, not kernel-operation errors, and should not be
 * caught by callers catching {@code KernelException}.
 */
public class MemoryCleanupException extends RuntimeException {
    public MemoryCleanupException(String message) {
        super(message);
    }

    public MemoryCleanupException(String message, Throwable cause) {
        super(message, cause);
    }
}
