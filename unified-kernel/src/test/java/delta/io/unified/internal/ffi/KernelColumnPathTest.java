package delta.io.unified.internal.ffi;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link KernelColumnPath}, checked against the encoding produced by Rust's
 * {@code ColumnName: Display} (see {@code kernel/src/expressions/column_names.rs}).
 */
class KernelColumnPathTest {

    @Test
    void parse_singleSimpleField() {
        assertEquals(List.of("id"), KernelColumnPath.parse("id"));
    }

    @Test
    void parse_multipleSimpleFields() {
        assertEquals(List.of("addr", "city"), KernelColumnPath.parse("addr.city"));
    }

    @Test
    void parse_escapedFieldContainingSeparator() {
        // ColumnName::new(["a", "b.c", "d"]).to_string() == "a.`b.c`.d"
        assertEquals(List.of("a", "b.c", "d"), KernelColumnPath.parse("a.`b.c`.d"));
    }

    @Test
    void parse_doubledBacktickIsLiteral() {
        // ColumnName::new(["a", "b.`c`.d", "e"]).to_string() == "a.`b.``c``.d`.e"
        assertEquals(
            List.of("a", "b.`c`.d", "e"),
            KernelColumnPath.parse("a.`b.``c``.d`.e"));
    }

    @Test
    void parse_columnMappingPhysicalNameArrivesEscaped() {
        // The hyphen is not a "simple" char, so the kernel backtick-quotes these.
        assertEquals(
            List.of("col-6f2a1e04-9c3b-4d5a-8e7f-0123456789ab"),
            KernelColumnPath.parse("`col-6f2a1e04-9c3b-4d5a-8e7f-0123456789ab`"));
    }

    @Test
    void parse_escapedEmptyAndDigitLeadingFields() {
        assertEquals(List.of(""), KernelColumnPath.parse("``"));
        assertEquals(List.of("1st"), KernelColumnPath.parse("`1st`"));
    }

    @Test
    void parse_whitespaceAroundSeparatorsIsInsignificant() {
        assertEquals(List.of("a", "b"), KernelColumnPath.parse(" a . b "));
    }

    @Test
    void parse_blankPathYieldsNoFields() {
        assertTrue(KernelColumnPath.parse("").isEmpty());
        assertTrue(KernelColumnPath.parse("   ").isEmpty());
    }

    @Test
    void parse_escapedFieldMixesSeparatorAndBacktick() {
        assertEquals(
            List.of("outer", "in.`ner", "leaf"),
            KernelColumnPath.parse("outer.`in.``ner`.leaf"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "`unterminated",      // no closing backtick
        "a.`b",               // no closing backtick after a valid field
        "a..b",               // empty unescaped field between separators
        "a.",                 // trailing separator with no field
        "a-b",                // '-' must have been escaped by the encoder
        "1st",                // unescaped digit-leading field
        "a,b",                // column-list form is not accepted here
        "a b",                // unescaped space
    })
    void parse_rejectsMalformedEncoding(String path) {
        assertThrows(IllegalArgumentException.class, () -> KernelColumnPath.parse(path));
    }

    @Test
    void parse_rejectsNull() {
        assertThrows(IllegalArgumentException.class, () -> KernelColumnPath.parse(null));
    }
}
