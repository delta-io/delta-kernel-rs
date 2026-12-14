package delta.io.unified.schema;

import java.util.Objects;

/** Java representation of kernel-rs schema::DataType. */
public sealed interface DataType permits DataType.Primitive, DataType.Decimal,
        DataType.Array, DataType.Map, DataType.Geometry, DataType.Geography, StructType {

    /** Parameterless kernel data types, including the typed null's Void type. */
    enum Primitive implements DataType {
        STRING, LONG, INTEGER, SHORT, BYTE, FLOAT, DOUBLE, BOOLEAN, BINARY, DATE,
        TIMESTAMP, TIMESTAMP_NTZ, VARIANT, VOID, INTERVAL_YEAR_MONTH, INTERVAL_DAY_TIME
    }

    record Decimal(int precision, int scale) implements DataType {
        public Decimal {
            if (precision < 1 || precision > 38 || scale < 0 || scale > precision) {
                throw new IllegalArgumentException("Invalid decimal precision or scale");
            }
        }
    }

    record Array(DataType elementType, boolean containsNull) implements DataType {
        public Array {
            Objects.requireNonNull(elementType, "elementType");
        }
    }

    record Map(DataType keyType, DataType valueType, boolean valueContainsNull) implements DataType {
        public Map {
            Objects.requireNonNull(keyType, "keyType");
            Objects.requireNonNull(valueType, "valueType");
        }
    }

    record Geometry(String crs) implements DataType {}

    record Geography(String crs, String algorithm) implements DataType {}
}
