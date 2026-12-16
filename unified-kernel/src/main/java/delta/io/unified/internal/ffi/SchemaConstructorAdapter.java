package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.FfiStrings;
import delta.io.unified.internal.ffi.UpcallGuard;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import jnr.ffi.Pointer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import delta.io.unified.exceptions.APIException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.MetadataMapVisitor;
import delta.io.unified.internal.schema.DataType;
import delta.io.unified.internal.schema.SchemaConstructor;

/**
 * Drives a typed {@link SchemaConstructor} from the kernel's
 * {@code visit_schema} id-tracking callback events: id-list bookkeeping typed
 * on the caller's {@code SchemaConstructor<S, F>}.
 *
 * <p>The kernel walks children before parents, so when {@code addField} is
 * called for a complex type the child list at {@code childListId} is already
 * populated. We build the child {@code F} via the appropriate
 * {@code construct*} method and append it to the sibling list at
 * {@code siblingListId}; the top-level list id flows back from the kernel
 * via {@code kernel_visit_schema}'s return value, which we hand to
 * {@link SchemaConstructor#constructSchema} to materialize the final
 * {@code S}.
 *
 * <p>Field metadata arrives typed: the kernel tags each value with a
 * {@code CMetadataValueKind} (see {@link #readFieldMetadata}), so numbers land as
 * {@code Long}, booleans as {@code Boolean}, and JSON as the nested
 * {@link Map}/{@link List} structure it describes.
 */
final class SchemaConstructorAdapter<S, F> {

    /**
     * Reads {@code VALUE_KIND_JSON} payloads. An {@link ObjectMapper} is thread-safe for reads
     * once configured, and this one is never reconfigured, so a single instance serves every
     * schema walk.
     *
     * <p>Trailing tokens fail the parse so that a payload like {@code 7 junk} is rejected
     * instead of silently becoming {@code 7}.
     */
    private static final ObjectMapper OBJECT_MAPPER =
        new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private final SchemaConstructor<S, F> sc;
    private final HashMap<Long, ArrayList<F>> lists = new HashMap<>();
    private long nextId = 0;

    SchemaConstructorAdapter(SchemaConstructor<S, F> sc) {
        this.sc = sc;
    }

    /**
     * Allocate a new field list and return its engine-side id. Mirrors
     * {@link SchemaKinds#allocateList}.
     */
    long allocateList(long reserve) {
        long id = nextId++;
        int cap = (reserve > 0 && reserve < Integer.MAX_VALUE) ? (int) reserve : 0;
        lists.put(id, new ArrayList<>(cap));
        return id;
    }

    /**
     * Append a field to {@code siblingListId} after constructing it through
     * {@link SchemaConstructor}. Reads the per-field {@code FieldMetadata}
     * from {@code metaPtr} via {@code visit_metadata_map}, which delivers each
     * value already typed (see {@link #readFieldMetadata}).
     */
    void addField(
            DeltaKernelLib lib, UpcallGuard guard,
            int kind, long siblingListId,
            String name, boolean isNullable,
            Pointer metaPtr, long childListId,
            int precision, int scale,
            String crs, String algorithm) {
        Map<String, Object> metadata = readFieldMetadata(lib, metaPtr, guard);
        F field =
            buildField(kind, name, isNullable, metadata, childListId, precision, scale,
                crs, algorithm);
        ArrayList<F> sibling = lists.computeIfAbsent(siblingListId, k -> new ArrayList<>());
        sibling.add(field);
    }

    /**
     * Materialize the final schema from the populated {@code topListId}.
     * Throws if the kernel returned an unknown id, the same protocol-breach
     * fail-fast that {@link SchemaKinds#buildResult} relies on (it
     * silently produced a malformed result by passing through a missing
     * list before).
     */
    S buildResult(long topListId) {
        ArrayList<F> top = lists.get(topListId);
        if (top == null) {
            throw new APIException(
                "SchemaConstructorAdapter: top-level list id=" + topListId
                    + " not found (current ids: " + lists.keySet() + ")");
        }
        return sc.constructSchema(Collections.unmodifiableList(top));
    }

    // Package-private for testing: addField requires a live DeltaKernelLib/UpcallGuard.
    F buildField(
            int kind, String name, boolean isNullable,
            Map<String, Object> metadata,
            long childListId, int precision, int scale,
            String crs, String algorithm) {
        return switch (kind) {
            case SchemaKinds.KIND_STRING ->
                sc.constructField(name, DataType.STRING, isNullable, metadata);
            case SchemaKinds.KIND_LONG ->
                sc.constructField(name, DataType.LONG, isNullable, metadata);
            case SchemaKinds.KIND_INTEGER ->
                sc.constructField(name, DataType.INTEGER, isNullable, metadata);
            case SchemaKinds.KIND_SHORT ->
                sc.constructField(name, DataType.SHORT, isNullable, metadata);
            case SchemaKinds.KIND_BYTE ->
                sc.constructField(name, DataType.BYTE, isNullable, metadata);
            case SchemaKinds.KIND_FLOAT ->
                sc.constructField(name, DataType.FLOAT, isNullable, metadata);
            case SchemaKinds.KIND_DOUBLE ->
                sc.constructField(name, DataType.DOUBLE, isNullable, metadata);
            case SchemaKinds.KIND_BOOLEAN ->
                sc.constructField(name, DataType.BOOLEAN, isNullable, metadata);
            case SchemaKinds.KIND_BINARY ->
                sc.constructField(name, DataType.BINARY, isNullable, metadata);
            case SchemaKinds.KIND_DATE ->
                sc.constructField(name, DataType.DATE, isNullable, metadata);
            case SchemaKinds.KIND_TIMESTAMP ->
                sc.constructField(name, DataType.TIMESTAMP, isNullable, metadata);
            case SchemaKinds.KIND_TIMESTAMP_NTZ ->
                sc.constructField(name, DataType.TIMESTAMP_NTZ, isNullable, metadata);
            case SchemaKinds.KIND_VARIANT ->
                sc.constructField(name, DataType.VARIANT, isNullable, metadata);
            case SchemaKinds.KIND_INTERVAL_YEAR_MONTH ->
                sc.constructField(name, DataType.INTERVAL_YEAR_MONTH, isNullable, metadata);
            case SchemaKinds.KIND_INTERVAL_DAY_TIME ->
                sc.constructField(name, DataType.INTERVAL_DAY_TIME, isNullable, metadata);
            case SchemaKinds.KIND_VOID ->
                sc.constructField(name, DataType.VOID, isNullable, metadata);
            case SchemaKinds.KIND_DECIMAL       -> sc.constructDecimal(
                name, (short) precision, (short) scale, isNullable, metadata);
            case SchemaKinds.KIND_STRUCT        -> sc.constructStruct(
                name, takeList(childListId, "struct"), isNullable, metadata);
            case SchemaKinds.KIND_ARRAY         -> sc.constructArray(
                name, takeSingleField(childListId, "array"), isNullable, metadata);
            case SchemaKinds.KIND_MAP           -> {
                List<F> kv = takeList(childListId, "map");
                if (kv.size() != 2) {
                    throw new APIException(
                        "SchemaConstructorAdapter: MAP child list expected 2 elements, got "
                            + kv.size());
                }
                yield sc.constructMap(name, kv.get(0), kv.get(1), isNullable, metadata);
            }
            case SchemaKinds.KIND_GEOMETRY      ->
                sc.constructGeometry(name, crs, isNullable, metadata);
            case SchemaKinds.KIND_GEOGRAPHY     ->
                sc.constructGeography(name, crs, algorithm, isNullable, metadata);
            case SchemaKinds.KIND_USER_DEFINED ->
                throw new APIException(
                    "User-defined schema type for field '" + name
                        + "' is unsupported by Unified Kernel");
            default ->
                throw new APIException(
                    "SchemaConstructorAdapter: unknown kind code " + kind);
        };
    }

    private List<F> takeList(long id, String contextLabel) {
        ArrayList<F> child = lists.remove(id);
        if (child == null) {
            throw new APIException(
                "SchemaConstructorAdapter: missing child list id=" + id
                    + " for " + contextLabel + " (current ids: " + lists.keySet() + ")");
        }
        return Collections.unmodifiableList(child);
    }

    private F takeSingleField(long id, String contextLabel) {
        List<F> child = takeList(id, contextLabel);
        if (child.isEmpty()) {
            throw new APIException(
                "SchemaConstructorAdapter: ARRAY child list expected 1 element, got 0");
        }
        if (child.size() != 1) {
            throw new APIException(
                "SchemaConstructorAdapter: ARRAY child list expected 1 element, got "
                    + child.size());
        }
        return child.get(0);
    }

    /**
     * Iterate the kernel's per-field {@code CMetadataMap*} into a Java map, typing
     * each value from its {@code CMetadataValueKind} tag via {@link #typeMetadataValue}.
     * The shared {@link UpcallGuard} captures any callback-thrown exception; we don't drain
     * it here because rethrow inside another upcall would mask the original error context
     * (see {@link SchemaWalk#walkSchema} for the matching pattern).
     */
    private static Map<String, Object> readFieldMetadata(
            DeltaKernelLib lib, Pointer metaPtr, UpcallGuard guard) {
        if (metaPtr == null || metaPtr.address() == 0) {
            return Collections.emptyMap();
        }
        Map<String, Object> entries = new LinkedHashMap<>();
        MetadataMapVisitor visitor = (ctx, kp, kl, kind, vp, vl) -> guard.run(() -> {
            String key = FfiStrings.readUtf8(kp, kl);
            String value = FfiStrings.readUtf8(vp, vl);
            entries.put(key, typeMetadataValue(key, kind, value));
        });
        guard.downcall(() -> lib.visit_metadata_map(metaPtr, null, visitor), visitor);
        return entries;
    }

    /**
     * Parse a metadata value string into its typed Java form using the kernel's
     * {@code CMetadataValueKind} tag. A malformed {@code KIND_NUMBER} value falls back to the
     * raw string; malformed JSON metadata is rejected.
     */
    // Package-private for testing: exercises the kind mapping without a live FFI walk.
    static Object typeMetadataValue(String key, int kind, String value) {
        return switch (kind) {
            case MetadataMapVisitor.VALUE_KIND_NUMBER -> {
                try {
                    yield Long.parseLong(value);
                } catch (NumberFormatException nfe) {
                    yield value;
                }
            }
            case MetadataMapVisitor.VALUE_KIND_BOOLEAN -> Boolean.parseBoolean(value);
            case MetadataMapVisitor.VALUE_KIND_STRING -> value;
            case MetadataMapVisitor.VALUE_KIND_JSON -> parseJsonValue(key, value);
            default ->
                throw new APIException(
                    "SchemaConstructorAdapter: unknown metadata value kind " + kind
                        + " for key '" + key + "'");
        };
    }

    /**
     * Parse a {@code VALUE_KIND_JSON} payload into maps, lists, or boxed scalars.
     */
    private static Object parseJsonValue(String key, String value) {
        try {
            JsonNode root = OBJECT_MAPPER.reader().readTree(value);
            if (root == null || root.isMissingNode()) {
                throw new APIException(
                    "Invalid JSON metadata value for key '" + key + "': " + value);
            }
            return fromJsonNode(key, root);
        } catch (JsonProcessingException e) {
            throw new APIException(
                "Invalid JSON metadata value for key '" + key + "': " + value, e);
        }
    }

    /** Recursive {@link JsonNode} to Java structure conversion for {@link #parseJsonValue}. */
    private static Object fromJsonNode(String key, JsonNode node) {
        if (node.isObject()) {
            Map<String, Object> entries = new LinkedHashMap<>();
            node.fields().forEachRemaining(
                field -> entries.put(field.getKey(), fromJsonNode(key, field.getValue())));
            return entries;
        }
        if (node.isArray()) {
            List<Object> elements = new ArrayList<>(node.size());
            Class<?> elementType = null;
            for (JsonNode elementNode : node) {
                Object element = fromJsonNode(key, elementNode);
                Class<?> currentType = metadataArrayElementType(key, node, element);
                if (elementType == null) {
                    elementType = currentType;
                } else if (elementType != currentType) {
                    throw unsupportedJsonMetadata(
                        key, node, "array elements must all have the same metadata type");
                }
                elements.add(element);
            }
            return elements;
        }
        if (node.isNull()) {
            return null;
        }
        // Integral before floating point: a Delta-spec'd JSON number such as a type change's
        // tableVersion is read back via FieldMetadata.getLong.
        if (node.isIntegralNumber()) {
            if (node.canConvertToLong()) {
                return node.longValue();
            }
            throw unsupportedJsonMetadata(
                key, node, "integer is outside the 64-bit signed range");
        }
        // isDouble/isFloat rather than isNumber, mirroring DataTypeJsonSerDe: a BigDecimal-backed
        // number would lose precision as a double, so reject it below.
        if (node.isDouble() || node.isFloat()) {
            double value = node.doubleValue();
            if (!Double.isFinite(value)) {
                throw unsupportedJsonMetadata(key, node, "floating-point value is not finite");
            }
            return value;
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        if (node.isTextual()) {
            return node.asText();
        }
        throw unsupportedJsonMetadata(
            key, node, "value cannot be represented as FieldMetadata");
    }

    private static Class<?> metadataArrayElementType(String key, JsonNode node, Object value) {
        if (value instanceof Map) {
            return Map.class;
        }
        if (value instanceof Long
                || value instanceof Double
                || value instanceof Boolean
                || value instanceof String) {
            return value.getClass();
        }
        throw unsupportedJsonMetadata(
            key, node, "array elements must be object, long, double, boolean, or string");
    }

    private static APIException unsupportedJsonMetadata(String key, JsonNode node, String reason) {
        return new APIException(
            "Unsupported JSON metadata value for key '" + key + "': " + node + " (" + reason
                + ")");
    }
}
