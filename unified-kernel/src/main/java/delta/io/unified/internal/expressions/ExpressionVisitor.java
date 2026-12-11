package delta.io.unified.internal.expressions;

/**
 * An engine needs to provide an expression visitor to allow predicate pushdown
 */
public interface ExpressionVisitor<T> {
    /** Visit the expression and return the ID produced for the root expression. */
    long visit(T expr, ExpressionItemVisitor itemVisitor);
}
