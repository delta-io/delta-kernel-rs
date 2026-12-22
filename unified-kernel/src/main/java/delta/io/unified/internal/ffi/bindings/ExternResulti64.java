package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Runtime;

/**
 * FFI mapping for the kernel's {@code struct ExternResulti64}:
 * <pre>
 *   typedef struct ExternResulti64 {
 *     ExternResulti64_Tag tag;
 *     union {
 *       struct { int64_t ok; };
 *       struct { void *err; };
 *     };
 *   } ExternResulti64;
 * </pre>
 *
 * <p>Same shape as {@link ExternResultHandleSharedSnapshot} except {@code ok} is
 * an {@code int64_t} (8-byte signed integer) rather than a handle pointer. The
 * union body is still 8 bytes wide because {@code int64_t} and a pointer are
 * both 8 bytes on every supported platform.
 */
public final class ExternResulti64 extends LongExternResult {

    public ExternResulti64(Runtime runtime) {
        super(runtime);
    }
}
