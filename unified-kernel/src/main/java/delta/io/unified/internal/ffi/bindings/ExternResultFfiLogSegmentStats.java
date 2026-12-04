package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import delta.io.unified.internal.ffi.ExternResult;

/** Result union for snapshot_log_segment_stats; the error pointer aliases the first payload. */
public final class ExternResultFfiLogSegmentStats extends Struct
        implements ExternResult<ExternResultFfiLogSegmentStats.Stats> {
    /** Native result for {@link delta.io.unified.Snapshot#logSegmentStats()}. */
    public record Stats(long numCommitFiles, long totalCommitFileBytes) {}

    public final Signed32 tag = new Signed32();
    public final Unsigned64 numCommitFiles = new Unsigned64();
    public final Unsigned64 totalCommitFileBytes = new Unsigned64();

    public ExternResultFfiLogSegmentStats(Runtime runtime) {
        super(runtime);
    }

    @Override public int tag() { return tag.intValue(); }
    @Override public Stats value() {
        return new Stats(numCommitFiles.get(), totalCommitFileBytes.get());
    }
    @Override public long errorAddress() { return numCommitFiles.get(); }
}
