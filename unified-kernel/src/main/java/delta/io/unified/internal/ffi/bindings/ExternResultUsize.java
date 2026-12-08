package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import delta.io.unified.internal.ffi.ExternResult;

/**
 * FFI mapping for the kernel's {@code ExternResultusize}. Returned by every
 * {@code visit_field_*} downcall and by {@code visit_expression_column} /
 * {@code visit_expression_literal_*}-with-error variants. The {@code ok}
 * variant carries a {@code uintptr_t} (8 bytes on every supported platform).
 */
public final class ExternResultUsize extends Struct implements ExternResult<Long> {

    public final Signed32 tag = new Signed32();
    public final UnsignedLong body = new UnsignedLong();

    public ExternResultUsize(Runtime runtime) {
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
