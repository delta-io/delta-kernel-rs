package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

/**
 * FFI mapping for the shim's flattened {@code ScanPlanResult} out struct (see
 * {@code native-ffi/kernel_helpers.c}), which unpacks the kernel's
 * {@code ExternResult<OptionalValue<KernelOwnedBytes>>} return of
 * {@code scan_declarative_metadata_plan}.
 *
 * <p>Layout: {@code Signed32 resultTag + Signed32 optionalTag + Pointer ptr +
 * Unsigned64 len}. On the OK path {@code optionalTag} is {@code SOME}/{@code NONE}
 * and {@code ptr}/{@code len} carry the plan bytes (SOME) or are zero (NONE); on
 * the ERR path {@code ptr} is the opaque error pointer.
 */
public final class ScanPlanResult extends Struct {

    public static final int RESULT_TAG_OK = 0;
    public static final int RESULT_TAG_ERR = 1;

    public static final int OPTIONAL_SOME = 0;
    public static final int OPTIONAL_NONE = 1;

    public final Signed32 resultTag = new Signed32();
    public final Signed32 optionalTag = new Signed32();
    public final Pointer ptr = new Pointer();
    public final Unsigned64 len = new Unsigned64();

    public ScanPlanResult(Runtime runtime) {
        super(runtime);
    }
}
