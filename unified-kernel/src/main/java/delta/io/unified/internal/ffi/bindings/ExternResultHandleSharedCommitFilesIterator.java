package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for {@code struct ExternResultHandleSharedCommitFilesIterator}.
 * Same flat layout as the other pointer-valued {@code ExternResult} variants.
 */
public final class ExternResultHandleSharedCommitFilesIterator extends PointerExternResult {

    public ExternResultHandleSharedCommitFilesIterator(Runtime runtime) {
        super(runtime);
    }
}
