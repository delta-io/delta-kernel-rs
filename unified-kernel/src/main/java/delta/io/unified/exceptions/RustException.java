package delta.io.unified.exceptions;

import java.util.List;

/**
 * A Rust Kernel {@code Error}: either a coded {@link RustKernelException} or a structured
 * {@link DeltaException}. Each variant preserves its native diagnostics.
 */
public abstract class RustException extends RuntimeException {
    private final String operation;
    private final List<String> sourceMessages;

    /** Creates a failure for an operation, which may be null when unavailable. */
    protected RustException(String operation, String message, Throwable cause) {
        super(message, cause);
        this.operation = operation;
        this.sourceMessages = List.of();
    }

    /** Creates a failure whose cause may be attached after the native call returns. */
    protected RustException(String operation, String message) {
        this(operation, message, List.of(), null, 0);
    }

    /** Creates a failure with native diagnostics and leaves its Java cause available. */
    protected RustException(
            String operation, String message, List<String> sourceMessages,
            String backtrace, long omittedSourceCount) {
        super(message);
        this.operation = operation;
        this.sourceMessages = List.copyOf(sourceMessages);
        if (backtrace != null || !this.sourceMessages.isEmpty()) {
            addSuppressed(new RustDiagnostics(this.sourceMessages, backtrace, omittedSourceCount));
        }
    }

    /** Returns the failing kernel operation, or null when it was not captured. */
    public String op() {
        return operation;
    }

    /**
     * Returns native source messages from the immediate cause to the root cause.
     * Long chains can omit intermediate sources.
     */
    public List<String> sourceMessages() {
        return sourceMessages;
    }

    /**
     * Diagnostics copied from a native error. The backtrace may be null when unavailable, and
     * the omitted count records any intermediate sources omitted from the message list.
     */
    public record Diagnostics(List<String> sourceMessages, String backtrace,
                              long omittedSourceCount) {

        /** Copies the source messages. Omitted sources require a retained first and last source. */
        public Diagnostics {
            sourceMessages = List.copyOf(sourceMessages);
            if (omittedSourceCount < 0 || (omittedSourceCount > 0 && sourceMessages.size() < 2)) {
                throw new IllegalArgumentException("Invalid omitted source count");
            }
        }
    }

    private static final class RustDiagnostics extends RuntimeException {
        RustDiagnostics(List<String> sources, String backtrace, long omittedSourceCount) {
            super(format(sources, backtrace, omittedSourceCount), null, false, false);
        }

        private static String format(List<String> sources, String backtrace, long omittedCount) {
            StringBuilder text = new StringBuilder("Rust error diagnostics");
            for (int index = 0; index < sources.size(); index++) {
                if (omittedCount > 0 && index == sources.size() - 1) {
                    text.append("\n\tRust sources omitted: ").append(omittedCount);
                }
                text.append("\n\tRust source: ").append(sources.get(index));
            }
            if (backtrace != null) {
                text.append("\n\tRust backtrace:\n").append(backtrace);
            }
            return text.toString();
        }
    }
}
