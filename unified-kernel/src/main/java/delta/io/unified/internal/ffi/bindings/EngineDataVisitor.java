package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the visitor parameter of the kernel's
 * {@code read_result_next}:
 * <pre>
 *   void (*engine_visitor)(NullableCvoid engine_context,
 *                          Handle&lt;ExclusiveEngineData&gt; engine_data);
 * </pre>
 *
 * <p>Invoked once per successful {@code read_result_next} call, handing over an
 * owned {@code ExclusiveEngineData} handle (one action batch), consumed by
 * {@code get_raw_arrow_data} or released with {@code free_engine_data}. Opaque
 * pointer, so it crosses as a {@link Pointer}.
 */
@FunctionalInterface
public interface EngineDataVisitor {

    @Delegate
    void call(Pointer context, Pointer engineDataHandle);
}
