package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.UpcallGuard;

import jnr.ffi.Pointer;

import delta.io.unified.internal.ffi.bindings.SchemaPushVisitorFn;
import delta.io.unified.internal.schema.SchemaVisitor;

/**
 * Bridges the kernel's {@code engine_schema_visitor_fn} upcall to a typed
 * engine-side {@link SchemaVisitor}. When the kernel calls back during
 * {@code scan_builder_with_schema} / {@code new_create_table_txn_builder}, this
 * class wraps the kernel-supplied state pointer in a
 * {@link SchemaItemVisitorAdapter} and delegates to the engine's typed walk.
 *
 * <p>The {@code engineData} pointer is unused; the captured schema lives on
 * this Java instance through the closure.
 *
 * <p>An exception out of {@link #call} would crash the JVM through the libffi
 * frame, so {@link UpcallGuard} catches and stashes it; {@link #call} then
 * returns the sentinel {@code -1} so the kernel sees the failure as a bad id
 * and bails out cleanly. The caller drains the guard after the kernel returns
 * and rethrows the captured Java exception.
 */
public final class SchemaVisitorReceiver<S> implements SchemaPushVisitorFn {

    private final S schema;
    private final SchemaVisitor<S> visitor;
    private final UpcallGuard guard;

    public SchemaVisitorReceiver(S schema, SchemaVisitor<S> visitor, UpcallGuard guard) {
        this.schema = schema;
        this.visitor = visitor;
        this.guard = guard;
    }

    @Override
    public long call(Pointer engineData, Pointer state) {
        return guard.runWith(
            () -> visitor.visit(schema, new SchemaItemVisitorAdapter(state, guard)),
            -1L);
    }
}
