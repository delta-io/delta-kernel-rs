package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

/**
 * FFI mapping for the kernel's {@code struct OptionalValueFfiFileStats}:
 * <pre>
 *   typedef struct FfiFileStats {
 *     int64_t num_files;
 *     int64_t table_size_bytes;
 *   } FfiFileStats;
 *
 *   typedef struct OptionalValueFfiFileStats {
 *     OptionalValueFfiFileStats_Tag tag;
 *     union { struct { struct FfiFileStats some; }; };
 *   } OptionalValueFfiFileStats;
 * </pre>
 *
 * <p>Unlike the {@code ExternResult*} structs, the tag here encodes presence
 * rather than success: {@link #TAG_SOME} means the snapshot's CRC carried
 * complete file stats, {@link #TAG_NONE} means it did not (no CRC at the
 * version, a stale CRC, or a CRC without complete file stats). There is no error
 * variant -- the kernel accessor cannot fail.
 *
 * <p>The nested union is flattened to the two payload fields, the same way
 * {@link ExternResultFfiCommitAt} flattens its {@code FfiCommitAt} body: FFI
 * mishandles nested {@code Union} members, and the layout is identical either
 * way (4-byte tag, 4 bytes of padding, then the two 8-byte payload slots at
 * offsets 8 and 16). Both payload fields are only meaningful when
 * {@code tag == TAG_SOME}.
 */
public final class OptionalValueFfiFileStats extends Struct {

    public static final int TAG_SOME = 0;
    public static final int TAG_NONE = 1;

    public final Signed32 tag = new Signed32();
    /** Number of active {@code Add} file actions; valid only when {@code tag == TAG_SOME}. */
    public final Signed64 numFiles = new Signed64();
    /** Sum of all active {@code Add} file sizes; valid only when {@code tag == TAG_SOME}. */
    public final Signed64 tableSizeBytes = new Signed64();

    public OptionalValueFfiFileStats(Runtime runtime) {
        super(runtime);
    }
}
