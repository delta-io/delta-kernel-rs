package delta.io.unified.expressions;

import java.math.BigInteger;
import java.util.Objects;
import delta.io.unified.schema.DataType;

/** Kernel scalar variants supported by the pinned expression FFI. */
public sealed interface Scalar {
    record IntegerValue(int value) implements Scalar {}
    record LongValue(long value) implements Scalar {}
    record ShortValue(short value) implements Scalar {}
    record ByteValue(byte value) implements Scalar {}
    record FloatValue(float value) implements Scalar {}
    record DoubleValue(double value) implements Scalar {}
    record StringValue(String value) implements Scalar {
        public StringValue { Objects.requireNonNull(value, "value"); }
    }
    record BooleanValue(boolean value) implements Scalar {}
    record TimestampValue(long value) implements Scalar {}
    record TimestampNtzValue(long value) implements Scalar {}
    record DateValue(int value) implements Scalar {}

    record DecimalValue(BigInteger unscaled, int precision, int scale) implements Scalar {
        public DecimalValue {
            Objects.requireNonNull(unscaled, "unscaled");
            if (unscaled.bitLength() > 127) {
                throw new IllegalArgumentException("Decimal exceeds signed 128-bit representation");
            }
            if (precision < 1 || precision > 38 || scale < 0 || scale > precision) {
                throw new IllegalArgumentException("Invalid decimal precision or scale");
            }
        }
    }

    record NullValue(DataType dataType) implements Scalar {
        public NullValue { Objects.requireNonNull(dataType, "dataType"); }
    }

    record BinaryValue(byte[] value) implements Scalar {
        public BinaryValue { value = Objects.requireNonNull(value, "value").clone(); }
        @Override public byte[] value() { return value.clone(); }
    }
}
