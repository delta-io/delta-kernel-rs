package delta.io.unified.internal.schema;

import java.util.List;
import java.util.Map;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

/** Materializes the Rust schema reported by the native visitor. */
public final class StructTypeConstructor implements SchemaConstructor<StructType, StructField> {
    public static final StructTypeConstructor INSTANCE = new StructTypeConstructor();

    private StructTypeConstructor() {}

    @Override
    public StructField constructField(
            String name, DataType type, boolean nullable, Map<String, Object> metadata) {
        return new StructField(name,
            delta.io.unified.schema.DataType.Primitive.valueOf(type.name()), nullable, metadata);
    }

    @Override
    public StructField constructDecimal(String name, short precision, short scale,
            boolean nullable, Map<String, Object> metadata) {
        return new StructField(name,
            new delta.io.unified.schema.DataType.Decimal(precision, scale), nullable, metadata);
    }

    @Override
    public StructField constructStruct(String name, List<StructField> fields,
            boolean nullable, Map<String, Object> metadata) {
        return new StructField(name, new StructType(fields), nullable, metadata);
    }

    @Override
    public StructField constructArray(String name, StructField element,
            boolean nullable, Map<String, Object> metadata) {
        return new StructField(name,
            new delta.io.unified.schema.DataType.Array(element.dataType(), element.nullable()),
            nullable, metadata);
    }

    @Override
    public StructField constructMap(String name, StructField key, StructField value,
            boolean nullable, Map<String, Object> metadata) {
        return new StructField(name, new delta.io.unified.schema.DataType.Map(
            key.dataType(), value.dataType(), value.nullable()), nullable, metadata);
    }

    @Override
    public StructField constructGeometry(String name, String crs,
            boolean nullable, Map<String, Object> metadata) {
        return new StructField(name,
            new delta.io.unified.schema.DataType.Geometry(crs), nullable, metadata);
    }

    @Override
    public StructField constructGeography(String name, String crs, String algorithm,
            boolean nullable, Map<String, Object> metadata) {
        return new StructField(name,
            new delta.io.unified.schema.DataType.Geography(crs, algorithm), nullable, metadata);
    }

    @Override
    public StructType constructSchema(List<StructField> fields) {
        return new StructType(fields);
    }
}
