package delta.io.unified.expressions;

import java.math.BigInteger;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests scalar value validation and ownership. */
class ScalarTest {

    @Test
    void decimalAcceptsSigned128BitBounds() {
        BigInteger minimum = BigInteger.ONE.shiftLeft(127).negate();
        BigInteger maximum = BigInteger.ONE.shiftLeft(127).subtract(BigInteger.ONE);

        assertEquals(minimum, new Scalar.DecimalValue(minimum, 38, 0).unscaled());
        assertEquals(maximum, new Scalar.DecimalValue(maximum, 38, 0).unscaled());
    }

    @Test
    void decimalRejectsValuesOutsideSigned128BitsAndInvalidTypeParameters() {
        BigInteger aboveMaximum = BigInteger.ONE.shiftLeft(127);
        BigInteger belowMinimum = aboveMaximum.negate().subtract(BigInteger.ONE);

        assertThrows(IllegalArgumentException.class,
                () -> new Scalar.DecimalValue(aboveMaximum, 38, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new Scalar.DecimalValue(belowMinimum, 38, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new Scalar.DecimalValue(BigInteger.ZERO, 0, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new Scalar.DecimalValue(BigInteger.ZERO, 10, 11));
    }

    @Test
    void binaryValueDefensivelyCopiesInputAndAccesses() {
        byte[] input = new byte[] {1, 2};
        Scalar.BinaryValue value = new Scalar.BinaryValue(input);

        input[0] = 9;
        byte[] returned = value.value();
        returned[1] = 9;

        assertArrayEquals(new byte[] {1, 2}, value.value());
    }

    @Test
    void referenceValuesRejectNull() {
        assertThrows(NullPointerException.class, () -> new Scalar.StringValue(null));
        assertThrows(NullPointerException.class, () -> new Scalar.BinaryValue(null));
        assertThrows(NullPointerException.class, () -> new Scalar.NullValue(null));
    }
}
