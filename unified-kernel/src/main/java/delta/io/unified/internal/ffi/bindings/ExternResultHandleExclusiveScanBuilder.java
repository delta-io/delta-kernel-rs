package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's
 * {@code ExternResultHandleExclusiveScanBuilder}. Returned by
 * {@code scan_builder_with_predicate} / {@code scan_builder_with_schema}: both
 * consume the input builder and (on OK) hand back a fresh
 * {@code HandleExclusiveScanBuilder}.
 */
public final class ExternResultHandleExclusiveScanBuilder extends PointerExternResult {

    public ExternResultHandleExclusiveScanBuilder(Runtime runtime) {
        super(runtime);
    }
}
