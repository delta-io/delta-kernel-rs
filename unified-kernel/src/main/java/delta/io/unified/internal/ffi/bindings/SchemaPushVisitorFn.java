package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * Engine-side visitor the kernel calls during
 * {@code scan_builder_with_schema} / {@code new_create_table_txn_builder}: walks
 * the engine's typed schema and, for each field, calls a {@code visit_field_*}
 * downcall on the kernel-supplied state, returning the top-level field id.
 *
 * <p>{@code engineData} is the opaque pointer the engine handed the kernel
 * inside {@code EngineSchema.schema}; the FFI side passes {@code null} because
 * the Java callback closure already carries its state.
 */
@FunctionalInterface
public interface SchemaPushVisitorFn {

    @Delegate
    long call(Pointer engineData, Pointer state);
}
