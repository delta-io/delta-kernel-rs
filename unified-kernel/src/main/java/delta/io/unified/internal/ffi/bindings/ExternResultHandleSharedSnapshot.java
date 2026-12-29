package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code struct ExternResultHandleSharedSnapshot}:
 * <pre>
 *   typedef struct ExternResultHandleSharedSnapshot {
 *     ExternResultHandleSharedSnapshot_Tag tag;
 *     union {
 *       struct { HandleSharedSnapshot ok; };
 *       struct { void *err; };
 *     };
 *   } ExternResultHandleSharedSnapshot;
 * </pre>
 *
 * <p>{@code tag == 0} means {@code ok} is valid; {@code tag == 1} means {@code err} is valid.
 * The two anonymous nested structs share one slot; {@link PointerExternResult}
 * maps it as a flat {@code Pointer} body because their overlap semantics are identical.
 */
public final class ExternResultHandleSharedSnapshot extends PointerExternResult {

    public ExternResultHandleSharedSnapshot(Runtime runtime) {
        super(runtime);
    }
}
