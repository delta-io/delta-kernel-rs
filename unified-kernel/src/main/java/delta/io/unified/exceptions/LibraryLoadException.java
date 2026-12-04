package delta.io.unified.exceptions;

/**
 * Thrown when the API is unable to load the native shared library of delta-kernel-rs.
 *
 * <p>Intentionally does not extend {@code KernelException}: library loading failures
 * are infrastructure errors that occur before any kernel operation and should not be
 * caught by callers catching {@code KernelException}.
 */
public class LibraryLoadException extends RuntimeException {
    public LibraryLoadException(String message) {
        super(message);
    }

    public LibraryLoadException(String message, Throwable cause) {
        super(message, cause);
    }
}
