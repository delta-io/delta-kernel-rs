package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback mapping for the kernel's {@code CIterNextFn} typedef:
 * <pre>
 *   typedef void (*CIterNextFn)(NullableCvoid state,
 *                               struct OptionalValue_EngineExecResult_T *out);
 * </pre>
 *
 * <p>An engine-owned plan iterator yields its next item by writing an
 * {@code OptionalValue<EngineExecResult<T>>} into {@code out}: {@code None} signals iteration is
 * complete, {@code Some(Success(item))} yields one item, and {@code Some(Failure(err))} reports
 * an engine-side error.
 */
@FunctionalInterface
public interface CIterNextFn {

    /**
     * @param state opaque engine iterator-state pointer (typically {@code null})
     * @param out   pointer to the kernel-owned, {@code Some(Uninit)}-initialized
     *              {@code OptionalValue<EngineExecResult<T>>} to populate
     */
    @Delegate
    void call(Pointer state, Pointer out);
}
