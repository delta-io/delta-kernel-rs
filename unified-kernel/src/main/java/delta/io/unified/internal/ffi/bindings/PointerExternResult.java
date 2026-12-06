package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import delta.io.unified.internal.ffi.ExternResult;

/** Common FFI layout for pointer-valued {@code ExternResult} structs. */
abstract class PointerExternResult extends Struct
        implements ExternResult<jnr.ffi.Pointer> {

    public final Signed32 tag = new Signed32();
    public final Pointer body = new Pointer();

    PointerExternResult(Runtime runtime) {
        super(runtime);
    }

    @Override
    public int tag() {
        return tag.intValue();
    }

    @Override
    public jnr.ffi.Pointer value() {
        return body.get();
    }

    @Override
    public long errorAddress() {
        jnr.ffi.Pointer error = body.get();
        return error == null ? 0L : error.address();
    }
}
