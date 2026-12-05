package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the {@code make_field_list} slot of the kernel's
 * {@code EngineSchemaVisitor}. The C trampoline forwards each kernel call to
 * this interface; the Java side allocates a fresh field list and returns its
 * stable engine-side id (the kernel later passes that id back to identify the
 * list when populating fields).
 */
@FunctionalInterface
public interface SchemaAllocFn {

    @Delegate
    long call(long reserve);
}
