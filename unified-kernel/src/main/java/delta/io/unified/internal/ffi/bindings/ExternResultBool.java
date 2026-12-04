package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import delta.io.unified.internal.ffi.ExternResult;

/**
 * FFI mapping for the kernel's {@code ExternResultbool}. The {@code ok}
 * variant carries a single {@code bool} but the union is 8 bytes wide so the
 * opaque error pointer fits, so we keep the body as {@link Signed64}; callers
 * read the low byte for the bool.
 */
public final class ExternResultBool extends Struct implements ExternResult<java.lang.Boolean> {

    public final Signed32 tag = new Signed32();
    public final Signed64 body = new Signed64();

    public ExternResultBool(Runtime runtime) {
        super(runtime);
    }

    @Override
    public int tag() {
        return tag.intValue();
    }

    @Override
    public java.lang.Boolean value() {
        return (body.get() & 0xFFL) != 0L;
    }

    @Override
    public long errorAddress() {
        return body.get();
    }
}
