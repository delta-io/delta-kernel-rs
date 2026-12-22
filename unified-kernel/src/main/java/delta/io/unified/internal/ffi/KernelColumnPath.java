package delta.io.unified.internal.ffi;

import java.util.ArrayList;
import java.util.List;

/**
 * Parser for the kernel's textual column-path encoding, the inverse of Rust's
 * {@code ColumnName: Display}.
 *
 * <p>A path is a {@code .}-separated list of field names. A field is wrapped in backticks when it
 * is empty, starts with an ASCII digit, or contains anything other than an ASCII alphanumeric or
 * {@code _}; inside such a field a literal backtick is doubled. So {@code a.`b.c`.d} is the
 * three-part path {@code [a, b.c, d]}, and {@code `x``y`} is the single field {@code x`y}.
 *
 * <p>Column-mapping physical identifiers (e.g. {@code col-<uuid>}) contain {@code -}, so the
 * kernel escapes them; a naive split on {@code .} would leave the backticks in the name.
 *
 * <p>Whitespace around separators and field names is insignificant. This parses a single path;
 * a {@code ,} is rejected as an invalid character.
 */
public final class KernelColumnPath {

    private final String path;
    private int pos;

    private KernelColumnPath(String path) {
        this.path = path;
    }

    /**
     * Split a kernel-encoded column path into its field names, unescaping each.
     *
     * @param path the encoded path, as emitted by Rust's {@code ColumnName: Display}.
     * @return the field names in order; empty only for a blank path.
     * @throws IllegalArgumentException if {@code path} is not a well-formed encoding (an
     *     unterminated backtick field, an unescaped special character, or a missing separator).
     */
    public static List<String> parse(String path) {
        if (path == null) {
            throw new IllegalArgumentException("Column path must not be null");
        }
        return new KernelColumnPath(path).parseFields();
    }

    private List<String> parseFields() {
        List<String> fields = new ArrayList<>();
        skipWhitespace();
        if (pos >= path.length()) {
            return fields;
        }
        while (true) {
            skipWhitespace();
            fields.add(peek() == '`' ? escapedField() : simpleField());
            skipWhitespace();
            if (pos >= path.length()) {
                return fields;
            }
            char c = path.charAt(pos++);
            if (c != '.') {
                throw new IllegalArgumentException(String.format(
                    "Invalid character '%c' at index %d of column path \"%s\"",
                    c, pos - 1, path));
            }
        }
    }

    /** Consume a backtick-quoted field, collapsing each doubled backtick to one. */
    private String escapedField() {
        pos++;  // opening backtick
        StringBuilder name = new StringBuilder();
        while (true) {
            if (pos >= path.length()) {
                throw new IllegalArgumentException(String.format(
                    "Unterminated '`' in column path \"%s\"", path));
            }
            char c = path.charAt(pos++);
            if (c == '`') {
                // A doubled backtick is a literal; a lone one closes the field.
                if (pos < path.length() && path.charAt(pos) == '`') {
                    pos++;
                } else {
                    return name.toString();
                }
            }
            name.append(c);
        }
    }

    /**
     * Consume an unquoted field. The kernel only emits these for names that need no escaping, so
     * anything else here means the path was not produced by (or has been corrupted since) the
     * kernel's encoder.
     */
    private String simpleField() {
        int start = pos;
        while (pos < path.length() && isSimpleChar(path.charAt(pos))) {
            pos++;
        }
        if (pos == start) {
            throw new IllegalArgumentException(String.format(
                "Expected a field name at index %d of column path \"%s\"", start, path));
        }
        if (Character.isDigit(path.charAt(start))) {
            throw new IllegalArgumentException(String.format(
                "Unescaped field name cannot start with a digit at index %d of column path \"%s\"",
                start, path));
        }
        return path.substring(start, pos);
    }

    private static boolean isSimpleChar(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
            || c == '_';
    }

    private char peek() {
        return pos < path.length() ? path.charAt(pos) : '\0';
    }

    private void skipWhitespace() {
        while (pos < path.length() && Character.isWhitespace(path.charAt(pos))) {
            pos++;
        }
    }
}
