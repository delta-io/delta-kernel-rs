package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

/** C OptionalValue containing an independently owned shared snapshot handle. */
public final class OptionalValueHandleSharedSnapshot extends Struct {
    public static final int TAG_SOME = 0;
    public static final int TAG_NONE = 1;

    public final Signed32 tag = new Signed32();
    public final Pointer some = new Pointer();

    /** Creates an optional snapshot value for the supplied runtime. */
    public OptionalValueHandleSharedSnapshot(Runtime runtime) {
        super(runtime);
    }
}
