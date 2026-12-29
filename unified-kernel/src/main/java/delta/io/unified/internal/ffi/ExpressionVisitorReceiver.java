package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.UpcallGuard;

import jnr.ffi.Pointer;

import delta.io.unified.internal.ffi.bindings.PredicatePushVisitorFn;
import delta.io.unified.internal.expressions.ExpressionVisitor;

/**
 * Bridges the kernel's {@code engine_predicate_visitor_fn} upcall to a typed
 * engine-side {@link ExpressionVisitor}.
 *
 * <p>UpcallGuard contract: any Java exception thrown by the typed
 * walk is captured and the call returns the sentinel {@code -1}; the kernel
 * surfaces a failed visit and the caller rethrows after draining the guard.
 */
public final class ExpressionVisitorReceiver<T> implements PredicatePushVisitorFn {

    private final T predicate;
    private final ExpressionVisitor<T> visitor;
    private final UpcallGuard guard;

    public ExpressionVisitorReceiver(
            T predicate, ExpressionVisitor<T> visitor, UpcallGuard guard) {
        this.predicate = predicate;
        this.visitor = visitor;
        this.guard = guard;
    }

    @Override
    public long call(Pointer engineData, Pointer state) {
        return guard.runWith(
            () -> visitor.visit(predicate, new ExpressionItemVisitorAdapter(state)),
            -1L);
    }
}
