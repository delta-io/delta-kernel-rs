package delta.io.unified.exceptions;

/**
 * Thrown when the eager deallocation is unsuccessful.
 *
 * <p>Intentionally does not extend {@code KernelException}: deallocation failures
 * are infrastructure errors, not kernel-operation errors, and should not be
 * caught by callers catching {@code KernelException}.
 */
public class EagerDeallocationException extends RuntimeException {
    public EagerDeallocationException(String message) {
        super(message);
    }

    public EagerDeallocationException(String message, Throwable cause) {
        super(message, cause);
    }
}
