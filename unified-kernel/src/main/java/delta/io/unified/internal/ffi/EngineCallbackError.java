package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;

import java.io.FileNotFoundException;
import java.nio.file.NoSuchFileException;

/**
 * Represents an error thrown by the engine during an upcall from the kernel.
 *
 * Encapsulates logic for converting a Java throwable into a kernel error code + message.
 */
public final class EngineCallbackError {

    static final int GENERIC_ERROR = 5;
    static final int FILE_NOT_FOUND_ERROR = 11;

    private final int errorCode;
    private final String message;

    private EngineCallbackError(int errorCode, String message) {
        this.errorCode = errorCode;
        this.message = message;
    }

    /**
     * Preserve the given callback failure and convert it into a kernel error code + message.
     */
    public static EngineCallbackError fromCallbackThrowable(Throwable throwable) {
        CallbackError.set(throwable);

        // Generate a message in the form of "<throwable class name>: <throwable message>".
        // If the throwable message is null, uses the class name only.
        String msg = throwable.getMessage();
        msg = msg == null
            ? throwable.getClass().getName()
            : throwable.getClass().getName() + ": " + msg;

        // Walk through the cause chain in order to identify known throwable types and then map them to
        // their appropriate kernel error codes.
        int errorCode = GENERIC_ERROR;
        for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
            // A not-found exception must reach the kernel as FileNotFound so it can apply its
            // recoverable handling (e.g. a missing _last_checkpoint means "no checkpoint" rather than
            // a fatal failure)
            if (cause instanceof FileNotFoundException || cause instanceof NoSuchFileException) {
                errorCode = FILE_NOT_FOUND_ERROR;
                break;
            }
            // TODO: Map remaining throwable types to their appropriate kernel error codes.

            if (cause.getCause() == cause) {
                break;
            }
        }
        return new EngineCallbackError(errorCode, msg);
    }

    public int errorCode() {
        return errorCode;
    }

    /**
     * Allocates a kernel string handle carrying this error's message.
     * Returns {@code null} if allocation fails (caller should handle this appropriately;
     * typically degrades to the kernel's Uninit internal error).
     */
    public Pointer allocateMessage() {
        return KernelStringHandle.allocateOrNull(message);
    }
}
