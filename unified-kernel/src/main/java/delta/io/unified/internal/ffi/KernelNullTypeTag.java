package delta.io.unified.internal.ffi;

import delta.io.unified.schema.DataType;

/** Decodes kernel-rs {@code FfiTypeDescriptor} tags. */
public final class KernelNullTypeTag {
    private KernelNullTypeTag() {}

    public static DataType toDataType(int tag, int precision, int scale) {
        return switch (tag) {
            case 0 -> DataType.Primitive.BOOLEAN;
            case 1 -> DataType.Primitive.BYTE;
            case 2 -> DataType.Primitive.SHORT;
            case 3 -> DataType.Primitive.INTEGER;
            case 4 -> DataType.Primitive.LONG;
            case 5 -> DataType.Primitive.FLOAT;
            case 6 -> DataType.Primitive.DOUBLE;
            case 7 -> DataType.Primitive.STRING;
            case 8 -> DataType.Primitive.BINARY;
            case 9 -> DataType.Primitive.DATE;
            case 10 -> DataType.Primitive.TIMESTAMP;
            case 11 -> DataType.Primitive.TIMESTAMP_NTZ;
            case 12 -> new DataType.Decimal(precision, scale);
            case 13 -> DataType.Primitive.INTERVAL_YEAR_MONTH;
            case 14 -> DataType.Primitive.INTERVAL_DAY_TIME;
            case 15 -> throw new UnsupportedOperationException(
                "A non-primitive type requires the full kernel schema");
            default -> throw new IllegalStateException("Unknown kernel type tag: " + tag);
        };
    }

    static int fromDataType(DataType type) {
        if (type instanceof DataType.Decimal) return 12;
        if (type instanceof DataType.Primitive primitive) {
            return switch (primitive) {
                case BOOLEAN -> 0;
                case BYTE -> 1;
                case SHORT -> 2;
                case INTEGER -> 3;
                case LONG -> 4;
                case FLOAT -> 5;
                case DOUBLE -> 6;
                case STRING -> 7;
                case BINARY -> 8;
                case DATE -> 9;
                case TIMESTAMP -> 10;
                case TIMESTAMP_NTZ -> 11;
                case INTERVAL_YEAR_MONTH -> 13;
                case INTERVAL_DAY_TIME -> 14;
                default -> throw new UnsupportedOperationException("Unsupported null type: " + type);
            };
        }
        throw new UnsupportedOperationException("Unsupported null type: " + type);
    }
}
