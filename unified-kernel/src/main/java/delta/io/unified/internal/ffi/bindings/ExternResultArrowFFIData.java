package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/** FFI mapping for {@code struct ExternResultArrowFFIData} (the return of
 *  {@code get_raw_arrow_data}). On {@link #TAG_OK} {@code body} is a
 *  {@code *mut ArrowFFIData} -- a kernel-allocated struct holding an inline
 *  {@code FFI_ArrowArray} (offset 0) followed by an inline {@code FFI_ArrowSchema}
 *  (offset 80). The engine imports them via the Arrow C Data Interface and then
 *  releases the container with {@code free_arrow_ffi_data}. Same flat layout as
 *  the other ExternResult variants (tag + Pointer body). */
public final class ExternResultArrowFFIData extends PointerExternResult {

    public ExternResultArrowFFIData(Runtime runtime) {
        super(runtime);
    }
}
