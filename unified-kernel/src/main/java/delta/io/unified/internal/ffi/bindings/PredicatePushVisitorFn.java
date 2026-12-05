package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * Engine-side visitor the kernel calls during
 * {@code scan_builder_with_predicate}: walks the engine's typed predicate AST
 * and, for each node, calls a {@code visit_predicate_*} or
 * {@code visit_expression_*} downcall on the kernel-supplied state, returning
 * the root expression id.
 */
@FunctionalInterface
public interface PredicatePushVisitorFn {

    @Delegate
    long call(Pointer engineData, Pointer state);
}
