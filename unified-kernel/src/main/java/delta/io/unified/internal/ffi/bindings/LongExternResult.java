package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import delta.io.unified.internal.ffi.ExternResult;

/** Common FFI layout for 64-bit scalar-valued {@code ExternResult} structs. */
abstract class LongExternResult extends Struct implements ExternResult<Long> {

    public final Signed32 tag = new Signed32();
    public final Signed64 body = new Signed64();

    LongExternResult(Runtime runtime) {
        super(runtime);
    }

    @Override
    public int tag() {
        return tag.intValue();
    }

    @Override
    public Long value() {
        return body.get();
    }

    @Override
    public long errorAddress() {
        return body.get();
    }
}
