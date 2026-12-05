package delta.io.unified.internal.expressions;

import delta.io.unified.expressions.Expression;
import delta.io.unified.expressions.Predicate;
import delta.io.unified.expressions.Scalar;

/** Post-order encoding of kernel expression values. */
public final class PredicateVisitor implements ExpressionVisitor<Predicate> {
    public static final PredicateVisitor INSTANCE = new PredicateVisitor();
    private PredicateVisitor() {}

    @Override
    public long visit(Predicate predicate, ExpressionItemVisitor visitor) {
        if (predicate instanceof Predicate.BooleanExpression booleanExpression) {
            return expression(booleanExpression.expression(), visitor);
        }
        if (predicate instanceof Predicate.Not not) {
            return visitor.visitNotPredicate(visit(not.predicate(), visitor));
        }
        if (predicate instanceof Predicate.Unary unary) {
            return visitor.visitIsNullPredicate(expression(unary.expression(), visitor));
        }
        if (predicate instanceof Predicate.Binary binary) {
            long left = expression(binary.left(), visitor);
            long right = expression(binary.right(), visitor);
            return switch (binary.op()) {
                case LESS_THAN -> visitor.visitLtPredicate(left, right);
                case GREATER_THAN -> visitor.visitGtPredicate(left, right);
                case EQUAL -> visitor.visitEqPredicate(left, right);
                case DISTINCT -> visitor.visitDistinctPredicate(left, right);
                case IN -> visitor.visitInPredicate(left, right);
            };
        }
        if (predicate instanceof Predicate.Junction junction) {
            long[] children = junction.predicates().stream()
                .mapToLong(child -> visit(child, visitor)).toArray();
            return junction.op() == Predicate.JunctionOp.AND
                ? visitor.visitAnd(children) : visitor.visitOr(children);
        }
        Predicate.Opaque opaque = (Predicate.Opaque) predicate;
        long[] children = opaque.expressions().stream()
            .mapToLong(child -> expression(child, visitor)).toArray();
        return opaque.evaluator().isPresent()
            ? visitor.visitOpaquePredicate(opaque.name(), children, opaque.evaluator().get())
            : visitor.visitOpaquePredicate(opaque.name(), children);
    }

    private long expression(Expression expression, ExpressionItemVisitor visitor) {
        if (expression instanceof Expression.Column column) {
            return visitor.visitColumnReference(column.path().toArray(String[]::new));
        }
        if (expression instanceof Expression.PredicateExpression nested) {
            return visit(nested.predicate(), visitor);
        }
        Scalar value = ((Expression.Literal) expression).value();
        if (value instanceof Scalar.IntegerValue scalar) {
            return visitor.visitIntLiteral(scalar.value());
        }
        if (value instanceof Scalar.LongValue scalar) {
            return visitor.visitLongLiteral(scalar.value());
        }
        if (value instanceof Scalar.ShortValue scalar) {
            return visitor.visitShortLiteral(scalar.value());
        }
        if (value instanceof Scalar.ByteValue scalar) {
            return visitor.visitByteLiteral(scalar.value());
        }
        if (value instanceof Scalar.FloatValue scalar) {
            return visitor.visitFloatLiteral(scalar.value());
        }
        if (value instanceof Scalar.DoubleValue scalar) {
            return visitor.visitDoubleLiteral(scalar.value());
        }
        if (value instanceof Scalar.StringValue scalar) {
            return visitor.visitStringLiteral(scalar.value());
        }
        if (value instanceof Scalar.BooleanValue scalar) {
            return visitor.visitBooleanLiteral(scalar.value());
        }
        if (value instanceof Scalar.TimestampValue scalar) {
            return visitor.visitTimestampLiteral(scalar.value());
        }
        if (value instanceof Scalar.TimestampNtzValue scalar) {
            return visitor.visitTimestampNtzLiteral(scalar.value());
        }
        if (value instanceof Scalar.DateValue scalar) {
            return visitor.visitDateLiteral(scalar.value());
        }
        if (value instanceof Scalar.NullValue scalar) {
            return visitor.visitNullLiteral(scalar.dataType());
        }
        if (value instanceof Scalar.BinaryValue scalar) {
            return visitor.visitBinaryLiteral(scalar.value());
        }
        Scalar.DecimalValue decimal = (Scalar.DecimalValue) value;
        return visitor.visitDecimalLiteral(decimal.unscaled().shiftRight(64).longValue(),
            decimal.unscaled().longValue(), decimal.precision(), decimal.scale());
    }
}
