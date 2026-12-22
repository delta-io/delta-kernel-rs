package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResultVersion}. Returned by
 * {@code get_earliest_commit}; the body is the earliest commit {@code Version}
 * (a {@code u64}). It uses the shared {@link LongExternResult} layout but remains
 * distinct because the kernel emits each result variant under a separate C typedef.
 */
public final class ExternResultVersion extends LongExternResult {

    public ExternResultVersion(Runtime runtime) {
        super(runtime);
    }
}
