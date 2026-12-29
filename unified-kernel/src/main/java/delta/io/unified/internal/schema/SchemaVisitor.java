package delta.io.unified.internal.schema;

/**
 * Engine-side visitor that encodes a schema of type {@code S} into a kernel schema
 * by calling the appropriate methods on a {@link SchemaItemVisitor}.
 * <p>
 * Implementations must perform a post-order (children-before-parents) traversal,
 * since {@link SchemaItemVisitor#visitStruct} requires the IDs of child fields
 * to be available before the struct can be created.
 *
 * <p>
 * The caller's schema representation cannot cross the native ABI directly. This visitor encodes
 * it into kernel-native memory through {@link SchemaItemVisitor}, using the same traversal model
 * as {@link ExpressionVisitor}.
 *
 * @param <S> the engine's schema representation type
 */
public interface SchemaVisitor<S> {
    /**
     * Walk {@code schema} and register each field via {@code visitor}.
     *
     * @param schema  the engine schema to encode
     * @param visitor the item visitor that creates kernel schema elements
     * @return the root schema ID (result of the final {@link SchemaItemVisitor#visitStruct} call)
     */
    long visit(S schema, SchemaItemVisitor visitor);
}
