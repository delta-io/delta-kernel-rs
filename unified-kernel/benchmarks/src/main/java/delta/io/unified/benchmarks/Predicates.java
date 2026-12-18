package delta.io.unified.benchmarks;

import delta.io.unified.expressions.Expression;
import delta.io.unified.expressions.Predicate;
import delta.io.unified.expressions.Scalar;
import delta.io.unified.schema.DataType;
import delta.io.unified.schema.StructField;
import delta.io.unified.schema.StructType;

import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Converts supported DAT integer comparisons into schema-typed Kernel predicates. */
final class Predicates {
    private static final Pattern COMPARISON =
            Pattern.compile("\\s*([A-Za-z_][A-Za-z_0-9]*)\\s*(<|=)\\s*(-?[0-9]+)\\s*");

    static Predicate parse(String sql, StructType schema) {
        Matcher matcher = COMPARISON.matcher(sql);
        if (!matcher.matches()) throw new IllegalArgumentException("Unsupported predicate: " + sql);
        String name = matcher.group(1);
        StructField field =
                schema.fields().stream()
                        .filter(f -> f.name().equals(name))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Unknown predicate column: " + name));
        long value;
        try {
            value = Long.parseLong(matcher.group(3));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Predicate integer out of range: " + sql, e);
        }
        DataType type = field.dataType();
        Scalar scalar;
        if (type == DataType.Primitive.LONG) scalar = new Scalar.LongValue(value);
        else if (type == DataType.Primitive.INTEGER
                && value >= Integer.MIN_VALUE
                && value <= Integer.MAX_VALUE) scalar = new Scalar.IntegerValue((int) value);
        else if (type == DataType.Primitive.SHORT
                && value >= Short.MIN_VALUE
                && value <= Short.MAX_VALUE) scalar = new Scalar.ShortValue((short) value);
        else if (type == DataType.Primitive.BYTE
                && value >= Byte.MIN_VALUE
                && value <= Byte.MAX_VALUE) scalar = new Scalar.ByteValue((byte) value);
        else
            throw new IllegalArgumentException(
                    "Unsupported predicate type or value for " + name + ": " + sql);
        Predicate.BinaryOp op =
                matcher.group(2).equals("<")
                        ? Predicate.BinaryOp.LESS_THAN
                        : Predicate.BinaryOp.EQUAL;
        return new Predicate.Binary(
                op, new Expression.Column(List.of(name)), new Expression.Literal(scalar));
    }
}
