package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/** FFI mapping for {@code struct ExternResultHandleExclusiveFileReadResultIterator}
 *  (the return of {@code commit_action_get_actions}). The caller drains the
 *  resulting iterator with {@code read_result_next} and releases it with
 *  {@code free_read_result_iter}. Same flat layout as the other ExternResult
 *  variants (tag + Pointer body). */
public final class ExternResultHandleExclusiveFileReadResultIterator
        extends PointerExternResult {

    public ExternResultHandleExclusiveFileReadResultIterator(Runtime runtime) {
        super(runtime);
    }
}
