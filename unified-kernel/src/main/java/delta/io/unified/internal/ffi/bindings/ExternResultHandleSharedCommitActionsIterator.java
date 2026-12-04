package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/** FFI mapping for {@code struct ExternResultHandleSharedCommitActionsIterator}
 *  (the return of {@code commit_range_commits} / {@code commit_range_commits_with_snapshot}).
 *  Same flat layout as the other ExternResult variants (tag + Pointer body). */
public final class ExternResultHandleSharedCommitActionsIterator extends PointerExternResult {

    public ExternResultHandleSharedCommitActionsIterator(Runtime runtime) {
        super(runtime);
    }
}
