package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import delta.io.unified.internal.ffi.ExternResult;

/**
 * FFI mapping for the kernel's {@code ExternResultFfiCommitAt}. Returned by
 * {@code latest_version_as_of} / {@code first_version_after}; the Ok body is an
 * {@code FfiCommitAt} -- a {@code (version, timestamp)} pair.
 *
 * <p>Unlike the other {@code ExternResult*} variants this one is 24 bytes, not
 * 16: its Ok body is a 16-byte struct rather than an 8-byte handle/scalar. The
 * layout is {@code tag(4) + pad(4) + union{ FfiCommitAt(16) | void*(8) }}.
 *
 * <p>On the {@code Err} path the union's first 8 bytes hold the
 * opaque error pointer; {@link #version} aliases that slot, so read it via
 * {@link #errorAddress()} when {@code tag == ExternResult.TAG_ERR}.
 */
public final class ExternResultFfiCommitAt extends Struct
        implements ExternResult<ExternResultFfiCommitAt.CommitAt> {

    public record CommitAt(long version, long timestamp) {}

    public final Signed32 tag = new Signed32();
    /** Ok: {@code FfiCommitAt.version} (a {@code u64}). Err: aliases opaque error pointer. */
    public final Signed64 version = new Signed64();
    /** Ok: {@code FfiCommitAt.timestamp} (ms since epoch). Unused on the Err path. */
    public final Signed64 timestamp = new Signed64();

    public ExternResultFfiCommitAt(Runtime runtime) {
        super(runtime);
    }

    @Override
    public int tag() {
        return tag.intValue();
    }

    @Override
    public CommitAt value() {
        return new CommitAt(version.get(), timestamp.get());
    }

    @Override
    public long errorAddress() {
        return version.get();
    }
}
