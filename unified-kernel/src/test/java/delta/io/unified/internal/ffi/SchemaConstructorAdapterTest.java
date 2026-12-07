package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.SchemaConstructorAdapter;

import com.fasterxml.jackson.core.JsonProcessingException;

import delta.io.unified.exceptions.APIException;
import delta.io.unified.internal.ffi.bindings.MetadataMapVisitor;
import org.junit.jupiter.api.Tag;
import delta.io.unified.internal.schema.DataType;
import delta.io.unified.internal.schema.SchemaConstructor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kind-code dispatch tests for {@link SchemaConstructorAdapter#buildField}.
 */
@Tag("native-only")
class SchemaConstructorAdapterTest {

    private static final Map<String, Object> EMPTY = Map.of();

    private static final class RecordingConstructor
            implements SchemaConstructor<List<String>, String> {
        @Override
        public String constructField(String name, DataType dataType, boolean isNullable,
                                     Map<String, Object> metadata) {
            return name + ":" + dataType;
        }

        @Override
        public String constructDecimal(String name, short precision, short scale,
                                       boolean isNullable, Map<String, Object> metadata) {
            return name + ":DECIMAL(" + precision + "," + scale + ")";
        }

        @Override
        public String constructStruct(String name, List<String> fields, boolean isNullable,
                                      Map<String, Object> metadata) {
            return name + ":STRUCT" + fields;
        }

        @Override
        public String constructArray(String name, String elementTypeField, boolean isNullable,
                                     Map<String, Object> metadata) {
            return name + ":ARRAY<" + elementTypeField + ">";
        }

        @Override
        public String constructMap(String name, String keyTypeField, String valueField,
                                   boolean isNullable, Map<String, Object> metadata) {
            return name + ":MAP<" + keyTypeField + "," + valueField + ">";
        }

        @Override
        public String constructGeometry(
                String name, String crs, boolean isNullable, Map<String, Object> metadata) {
            return name + ":GEOMETRY(" + crs + ")";
        }

        @Override
        public String constructGeography(
                String name, String crs, String algorithm, boolean isNullable,
                Map<String, Object> metadata) {
            return name + ":GEOGRAPHY(" + crs + "," + algorithm + ")";
        }

        @Override
        public List<String> constructSchema(List<String> fields) {
            return fields;
        }
    }

    private static SchemaConstructorAdapter<List<String>, String> newAdapter() {
        return new SchemaConstructorAdapter<>(new RecordingConstructor());
    }

    @Test
    void buildField_voidKind_mapsToConcreteType() {
        assertEquals(
            "v:" + DataType.VOID,
            newAdapter().buildField(
                SchemaKinds.KIND_VOID, "v", true, EMPTY, -1, 0, 0, "", ""));
    }

    @ParameterizedTest
    @MethodSource("intervalKindCases")
    void buildField_intervalKinds_mapToConcreteType(int kind, DataType expected) {
        assertEquals(
            "i:" + expected,
            newAdapter().buildField(kind, "i", true, EMPTY, -1, 0, 0, "", ""));
    }

    private static Stream<Arguments> intervalKindCases() {
        return Stream.of(
            Arguments.of(
                SchemaKinds.KIND_INTERVAL_YEAR_MONTH, DataType.INTERVAL_YEAR_MONTH),
            Arguments.of(
                SchemaKinds.KIND_INTERVAL_DAY_TIME, DataType.INTERVAL_DAY_TIME));
    }

    @Test
    void buildField_genuinelyUnknownKind_stillThrowsApiException() {
        int unknownKind = 999;
        APIException e = assertThrows(
            APIException.class,
            () -> newAdapter().buildField(unknownKind, "x", true, EMPTY, -1, 0, 0, "", ""));
        assertTrue(e.getMessage().contains(Integer.toString(unknownKind)));
    }

    @Test
    void buildField_userDefinedKind_rejectsUnsupportedType() {
        APIException error = assertThrows(APIException.class, () -> newAdapter().buildField(
            SchemaKinds.KIND_USER_DEFINED, "udt", true, EMPTY, -1, 0, 0, "", ""));
        assertTrue(error.getMessage().contains("User-defined"));
        assertTrue(error.getMessage().contains("udt"));
    }

    @Test
    void buildField_representableKind_stillDispatches() {
        assertEquals(
            "s:STRING",
            newAdapter().buildField(
                SchemaKinds.KIND_STRING, "s", true, EMPTY, -1, 0, 0, "", ""));
    }

    @Test
    void buildField_geometryKind_passesCrs() {
        assertEquals(
            "g:GEOMETRY(OGC:CRS84)",
            newAdapter().buildField(
                SchemaKinds.KIND_GEOMETRY, "g", true, EMPTY, -1, 0, 0,
                "OGC:CRS84", ""));
    }

    @Test
    void buildField_geographyKind_passesCrsAndAlgorithm() {
        assertEquals(
            "g:GEOGRAPHY(OGC:CRS84,spherical)",
            newAdapter().buildField(
                SchemaKinds.KIND_GEOGRAPHY, "g", true, EMPTY, -1, 0, 0,
                "OGC:CRS84", "spherical"));
    }

    // === Typed field-metadata value mapping (CMetadataValueKind) ================

    /**
     * The whole scalar side of the kind table. The key is passed through only to name the offending
     * entry in an error, so each row uses the real Delta key that exercises that kind.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("scalarKindCases")
    void typeMetadataValue_typesScalarsByKind(
            String description, String key, int kind, String payload, Object expected) {
        assertEquals(expected, SchemaConstructorAdapter.typeMetadataValue(key, kind, payload));
    }

    private static Stream<Arguments> scalarKindCases() {
        return Stream.of(
            Arguments.of("NUMBER parses to Long",
                "delta.columnMapping.id", MetadataMapVisitor.VALUE_KIND_NUMBER, "42", 42L),
            // A malformed value keeps the raw string so the walk still completes; the typed read
            // at the point of use reports the mismatch.
            Arguments.of("malformed NUMBER falls back to the raw text",
                "delta.columnMapping.id", MetadataMapVisitor.VALUE_KIND_NUMBER, "not-a-number",
                "not-a-number"),
            Arguments.of("BOOLEAN true parses to Boolean",
                "k", MetadataMapVisitor.VALUE_KIND_BOOLEAN, "true", true),
            Arguments.of("BOOLEAN false parses to Boolean",
                "k", MetadataMapVisitor.VALUE_KIND_BOOLEAN, "false", false),
            Arguments.of("STRING is returned verbatim",
                "delta.columnMapping.physicalName", MetadataMapVisitor.VALUE_KIND_STRING,
                "col-abc123", "col-abc123"),
            Arguments.of("JSON integer parses to Long",
                "k", MetadataMapVisitor.VALUE_KIND_JSON, "7", 7L),
            Arguments.of("JSON string parses unquoted",
                "k", MetadataMapVisitor.VALUE_KIND_JSON, "\"plain\"", "plain"),
            Arguments.of("JSON boolean parses to Boolean",
                "k", MetadataMapVisitor.VALUE_KIND_JSON, "true", true),
            Arguments.of("JSON fraction parses to Double",
                "k", MetadataMapVisitor.VALUE_KIND_JSON, "1.5", 1.5d),
            Arguments.of("JSON null parses to null",
                "k", MetadataMapVisitor.VALUE_KIND_JSON, "null", null));
    }

    /** Malformed JSON metadata is rejected at the schema bridge boundary. */
    @ParameterizedTest(name = "invalid JSON for [{0}]")
    @ValueSource(strings = {
        "[{\"toType\":",  // truncated
        "",               // empty
        "7 junk",         // trailing tokens after a valid value
        "{}{}"            // two documents
    })
    void typeMetadataValue_malformedJson_throwsApiException(String payload) {
        APIException e = assertThrows(
            APIException.class,
            () -> SchemaConstructorAdapter.typeMetadataValue(
                "delta.typeChanges", MetadataMapVisitor.VALUE_KIND_JSON, payload));
        assertTrue(e.getMessage().contains("delta.typeChanges"));
        assertTrue(e.getMessage().contains(payload));
        assertTrue(e.getCause() == null || e.getCause() instanceof JsonProcessingException);
    }

    /** Valid JSON with no FieldMetadata representation is rejected. */
    @ParameterizedTest(name = "unsupported JSON for [{0}]")
    @ValueSource(strings = {
        "9223372036854775808",
        "-9223372036854775809",
        "1e309",
        "[null]",
        "[[1]]",
        "[1,\"two\"]"
    })
    void typeMetadataValue_unrepresentableJson_throwsApiException(String payload) {
        APIException e = assertThrows(
            APIException.class,
            () -> SchemaConstructorAdapter.typeMetadataValue(
                "delta.typeChanges", MetadataMapVisitor.VALUE_KIND_JSON, payload));
        assertTrue(e.getMessage().contains("delta.typeChanges"));
        assertTrue(e.getMessage().contains("JSON metadata"));
    }

    /** The two protocol shapes, plus arbitrary nesting between them. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("jsonStructureCases")
    void typeMetadataValue_parsesJsonStructures(
            String description, String key, String payload, Object expected) {
        assertEquals(
            expected,
            SchemaConstructorAdapter.typeMetadataValue(
                key, MetadataMapVisitor.VALUE_KIND_JSON, payload));
    }

    private static Stream<Arguments> jsonStructureCases() {
        return Stream.of(
            Arguments.of("__COLLATIONS is an object keyed by field path",
                "__COLLATIONS", "{\"a.element\":\"icu.UTF8_LCASE\"}",
                orderedMap("a.element", "icu.UTF8_LCASE")),
            // tableVersion must be a Long, since FieldMetadata.getLong reads it back.
            Arguments.of("delta.typeChanges is an array of objects",
                "delta.typeChanges",
                "[{\"fromType\":\"integer\",\"toType\":\"string\",\"tableVersion\":2}]",
                List.of(orderedMap(
                    "fromType", "integer", "toType", "string", "tableVersion", 2L))),
            Arguments.of("objects, arrays and nulls nest to any depth",
                "k", "{\"outer\":{\"inner\":[true,false]},\"ratio\":1.5,\"absent\":null}",
                orderedMap(
                    "outer", orderedMap("inner", List.of(true, false)),
                    "ratio", 1.5d,
                    "absent", null)));
    }

    /** An insertion-ordered map that, unlike {@code Map.of}, accepts a null value. */
    private static Map<String, Object> orderedMap(Object... keysAndValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }
        return map;
    }

    @Test
    void typeMetadataValue_unknownKind_throwsApiException() {
        int unknownKind = 99;
        APIException e = assertThrows(
            APIException.class,
            () -> SchemaConstructorAdapter.typeMetadataValue("k", unknownKind, "v"));
        assertTrue(e.getMessage().contains(Integer.toString(unknownKind)));
    }
}
