package delta.io.unified.internal.schema;

import java.util.Map;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

/** Encodes kernel schema values through the FFI's post-order schema visitor. */
public final class StructTypeVisitor implements SchemaVisitor<StructType> {
    public static final StructTypeVisitor INSTANCE = new StructTypeVisitor();
    private StructTypeVisitor() {}

    @Override
    public long visit(StructType schema, SchemaItemVisitor visitor) {
        return visitField(new StructField("", schema, false, Map.of()), visitor);
    }

    private long visitField(StructField field, SchemaItemVisitor visitor) {
        String name = field.name();
        boolean nullable = field.nullable();
        Map<String, Object> metadata = field.metadata();
        DataType type = field.dataType();
        if (type instanceof StructType struct) {
            long[] children = struct.fields().stream()
                .mapToLong(child -> visitField(child, visitor)).toArray();
            return visitor.visitStruct(name, children, nullable, metadata);
        }
        if (type instanceof DataType.Decimal decimal) {
            return visitor.visitDecimal(name, (byte) decimal.precision(),
                (byte) decimal.scale(), nullable, metadata);
        }
        if (type instanceof DataType.Array array) {
            long child = visitField(new StructField("element", array.elementType(),
                array.containsNull(), Map.of()), visitor);
            return visitor.visitArray(name, child, nullable, metadata);
        }
        if (type instanceof DataType.Map map) {
            long key = visitField(new StructField("key", map.keyType(), false, Map.of()), visitor);
            long value = visitField(new StructField("value", map.valueType(),
                map.valueContainsNull(), Map.of()), visitor);
            return visitor.visitMap(name, key, value, nullable, metadata);
        }
        if (type instanceof DataType.Geometry geometry) {
            return visitor.visitGeometry(name, nullable, geometry.crs(), metadata);
        }
        if (type instanceof DataType.Geography geography) {
            return visitor.visitGeography(name, nullable, geography.crs(),
                geography.algorithm(), metadata);
        }
        return switch ((DataType.Primitive) type) {
            case BOOLEAN -> visitor.visitBoolean(name, nullable, metadata);
            case BYTE -> visitor.visitByte(name, nullable, metadata);
            case SHORT -> visitor.visitShort(name, nullable, metadata);
            case INTEGER -> visitor.visitInteger(name, nullable, metadata);
            case LONG -> visitor.visitLong(name, nullable, metadata);
            case FLOAT -> visitor.visitFloat(name, nullable, metadata);
            case DOUBLE -> visitor.visitDouble(name, nullable, metadata);
            case STRING -> visitor.visitString(name, nullable, metadata);
            case BINARY -> visitor.visitBinary(name, nullable, metadata);
            case DATE -> visitor.visitDate(name, nullable, metadata);
            case TIMESTAMP -> visitor.visitTimestamp(name, nullable, metadata);
            case TIMESTAMP_NTZ -> visitor.visitTimestampNtz(name, nullable, metadata);
            case INTERVAL_YEAR_MONTH -> visitor.visitIntervalYearMonth(name, nullable, metadata);
            case INTERVAL_DAY_TIME -> visitor.visitIntervalDayTime(name, nullable, metadata);
            case VOID -> visitor.visitVoid(name, nullable, metadata);
            case VARIANT -> {
                long value = visitor.visitBinary("value", false, Map.of());
                long variantMetadata = visitor.visitBinary("metadata", false, Map.of());
                long storage = visitor.visitStruct("variant",
                    new long[] {value, variantMetadata}, false, Map.of());
                yield visitor.visitVariant(name, storage, nullable, metadata);
            }
        };
    }
}
