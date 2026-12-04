package delta.io.unified.internal.schema;

import java.util.Map;

/**
 * Callback interface for building a kernel schema element-by-element.
 * Implementations call the appropriate method for each field, bottom-up: leaf fields
 * must be visited before the structs that contain them.
 *
 * <p>Each method returns an opaque ID that identifies the newly created field.
 * IDs are consumed when referenced by a parent struct ({@link #visitStruct}).
 * The ID returned by the final {@link #visitStruct} call is the root schema ID
 * that should be returned from {@link SchemaVisitor#visit}.
 */
public interface SchemaItemVisitor {
    long visitString(String name, boolean nullable, Map<String, Object> metadata);
    long visitLong(String name, boolean nullable, Map<String, Object> metadata);
    long visitInteger(String name, boolean nullable, Map<String, Object> metadata);
    long visitShort(String name, boolean nullable, Map<String, Object> metadata);
    long visitByte(String name, boolean nullable, Map<String, Object> metadata);
    long visitFloat(String name, boolean nullable, Map<String, Object> metadata);
    long visitDouble(String name, boolean nullable, Map<String, Object> metadata);
    long visitBoolean(String name, boolean nullable, Map<String, Object> metadata);
    long visitBinary(String name, boolean nullable, Map<String, Object> metadata);
    long visitDate(String name, boolean nullable, Map<String, Object> metadata);
    long visitTimestamp(String name, boolean nullable, Map<String, Object> metadata);
    long visitTimestampNtz(String name, boolean nullable, Map<String, Object> metadata);
    long visitIntervalYearMonth(String name, boolean nullable, Map<String, Object> metadata);
    long visitIntervalDayTime(String name, boolean nullable, Map<String, Object> metadata);
    long visitVoid(String name, boolean nullable, Map<String, Object> metadata);

    /**
     * Precision and scale use {@code byte} (matching Rust FFI u8); the Delta spec limits both to
     * 38.
     */
    long visitDecimal(
        String name,
        byte precision,
        byte scale,
        boolean nullable,
        Map<String, Object> metadata);

    /**
     * Create a struct field whose children are identified by {@code fieldIds}.
     * All IDs in {@code fieldIds} must have been returned by previous visit calls
     * and not yet consumed. The root schema is also created via this method
     * (the name of the root struct is ignored by the kernel).
     */
    long visitStruct(
        String name, long[] fieldIds, boolean nullable, Map<String, Object> metadata);

    /**
     * Create an array field. The element type is identified by {@code elementTypeId},
     * which must have been returned by a previous visit call. The element's nullability
     * is inherited from the field referenced by {@code elementTypeId}.
     */
    long visitArray(
        String name, long elementTypeId, boolean nullable, Map<String, Object> metadata);

    /**
     * Create a map field. The key and value types are identified by {@code keyTypeId}
     * and {@code valueTypeId}, which must have been returned by previous visit calls.
     * Map keys are never nullable; value nullability is inherited from the field
     * referenced by {@code valueTypeId}.
     */
    long visitMap(
        String name,
        long keyTypeId,
        long valueTypeId,
        boolean nullable,
        Map<String, Object> metadata);

    /**
     * Create a variant field. The variant's internal structure is identified by
     * {@code variantStructId}, which must reference a struct field created by a
     * previous {@link #visitStruct} call.
     */
    long visitVariant(
        String name, long variantStructId, boolean nullable, Map<String, Object> metadata);

    long visitGeometry(
        String name, boolean nullable, String crs, Map<String, Object> metadata);

    long visitGeography(
        String name,
        boolean nullable,
        String crs,
        String algorithm,
        Map<String, Object> metadata);
}
