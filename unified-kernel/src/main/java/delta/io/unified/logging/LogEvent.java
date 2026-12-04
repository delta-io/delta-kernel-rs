package delta.io.unified.logging;

/**
 * A copied native diagnostic, safe to retain after delivery.
 *
 * @param level native event severity
 * @param message UTF-8 text, truncated with a marker above the decoding limit
 * @param target native module or tracing target
 * @param line unsigned source line, or zero when unknown
 * @param file source file, or an empty string when unknown
 */
public record LogEvent(Level level, String message, String target, long line, String file) {}
