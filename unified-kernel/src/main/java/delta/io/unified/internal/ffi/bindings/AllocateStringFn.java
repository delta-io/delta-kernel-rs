package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback mapping for the kernel's {@code AllocateStringFn} typedef:
 * <pre>
 *   typedef NullableCvoid (*AllocateStringFn)(struct KernelStringSlice kernel_str);
 * </pre>
 *
 * <p>The kernel calls this with a string slice it owns; the engine allocates
 * a string-shaped value (e.g. a {@code String*} or just an opaque token) and
 * returns it. The kernel typically threads this allocated pointer back as the
 * surrounding function's return value -- but for simple "give me the string"
 * use cases, the engine can capture the bytes during the callback and return
 * any pointer (including null), since the surrounding return is discarded.
 *
 * <p>Slice is split into {@code (Pointer, long)} for the usual ABI reason --
 * see {@link KernelStringSlice} for the canonical explanation.
 */
@FunctionalInterface
public interface AllocateStringFn {

    @Delegate
    Pointer call(Pointer slicePtr, long sliceLen);
}
