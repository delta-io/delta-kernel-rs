package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code ExternResult<*mut ScanMetadataArrowResult>}
 * (the return type of {@code scan_metadata_next_arrow}).
 *
 * <p>{@code body} on success is a pointer to a heap-allocated
 * {@code ScanMetadataArrowResult} struct laid out as:
 *
 * <pre>
 *   struct ScanMetadataArrowResult {
 *     FFI_ArrowArray  array;            // 80 bytes per Arrow C Data Interface
 *     FFI_ArrowSchema schema;           // 72 bytes
 *     KernelBoolSlice selection_vector; // 16 bytes (ptr + len)
 *     CTransforms*    transforms;       // 8 bytes (opaque)
 *   }
 * </pre>
 *
 * <p>The engine reads the inline arrays/schema by computing addresses at the
 * fixed offsets (see {@code ScanMetadataIteratorImpl}), passes those to Arrow Java
 * for consumption, then frees the kernel struct via
 * {@code free_scan_metadata_arrow_result}.
 */
public final class ExternResultArrowResultPtr extends PointerExternResult {

    public ExternResultArrowResultPtr(Runtime runtime) {
        super(runtime);
    }
}
