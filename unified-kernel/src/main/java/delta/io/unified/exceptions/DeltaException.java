package delta.io.unified.exceptions;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** A Rust {@code Error::Delta} with its condition, SQLSTATE, parameters, and rendered message. */
public final class DeltaException extends RustException {
    private final String condition;
    private final String sqlState;
    private final Map<String, String> parameters;
    // TODO(#4123): Move the accessor to RustException when KernelErrorInfo exports a backtrace.
    private final String backtrace;

    /** Copies the error diagnostics; {@code sqlState} may be null when undefined. */
    public DeltaException(
            String operation, String condition, String sqlState,
            Map<String, String> parameters, String message) {
        this(operation, condition, sqlState, parameters, message,
            new Diagnostics(List.of(), null, 0));
    }

    /** Copies the Delta error fields and native diagnostics. The SQLSTATE may be null. */
    public DeltaException(
            String operation, String condition, String sqlState,
            Map<String, String> parameters, String message, Diagnostics diagnostics) {
        super(operation, message, diagnostics.sourceMessages(), diagnostics.backtrace(),
            diagnostics.omittedSourceCount());
        this.condition = Objects.requireNonNull(condition, "condition");
        this.sqlState = sqlState;
        this.parameters = Collections.unmodifiableMap(new LinkedHashMap<>(parameters));
        this.backtrace = diagnostics.backtrace();
    }

    /** Returns the stable Delta error condition. */
    public String condition() {
        return condition;
    }

    /** Returns the SQLSTATE, or empty when the error condition defines none. */
    public Optional<String> sqlState() {
        return Optional.ofNullable(sqlState);
    }

    /** Returns the named parameters in error-message template order. */
    public Map<String, String> parameters() {
        return parameters;
    }

    /** Returns the construction-site Rust backtrace, or empty when unavailable. */
    public Optional<String> backtrace() {
        return Optional.ofNullable(backtrace);
    }
}
