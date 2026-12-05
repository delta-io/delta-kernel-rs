package delta.io.unified.schema;

import java.util.List;

/** Ordered kernel-rs struct fields. */
public record StructType(List<StructField> fields) implements DataType {
    public StructType {
        fields = List.copyOf(fields);
    }
}
