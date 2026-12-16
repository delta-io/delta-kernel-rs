package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/** FFI mapping for {@code struct ExternResultHandleSharedCommitRange}
 *  (the return of {@code commit_range_builder_build}). Same flat layout as the
 *  other ExternResult variants (tag + Pointer body). */
public final class ExternResultHandleSharedCommitRange extends PointerExternResult {

    public ExternResultHandleSharedCommitRange(Runtime runtime) {
        super(runtime);
    }
}
