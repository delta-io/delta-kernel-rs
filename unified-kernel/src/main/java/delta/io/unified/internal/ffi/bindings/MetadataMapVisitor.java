package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the visitor parameter of the kernel's {@code visit_metadata_map}:
 * <pre>
 *   void (*visitor)(NullableCvoid engine_context,
 *                   struct KernelStringSlice key,
 *                   CMetadataValueKind kind,
 *                   struct KernelStringSlice value);
 * </pre>
 *
 * <p>This visitor walks a kernel {@code CMetadataMap} -- a per-field
 * {@code FieldMetadata} map that preserves each
 * value's Delta type. The value is always rendered to a string; {@code kind}
 * (one of the {@code VALUE_KIND_*} constants below, mirroring the kernel's
 * {@code CMetadataValueKind}) tells the engine how to parse it back into a typed value.
 *
 * <p>Both slices are split into {@code (Pointer, long)} for the usual ABI reason -- see
 * {@link KernelStringSlice} for the canonical explanation. With the 4-byte {@code kind}
 * between the two slices, the flattened 6-argument signature lands in exactly the SysV
 * x86_64 argument registers the struct-by-value version would use
 * ({@code rdi, rsi, rdx, ecx, r8, r9}), so no C trampoline is needed.
 */
@FunctionalInterface
public interface MetadataMapVisitor {

    /** {@code MetadataValue::Number} -- an i64; parse the value with {@code Long.parseLong}. */
    int VALUE_KIND_NUMBER = 0;
    /** {@code MetadataValue::String} -- the value is the string itself. */
    int VALUE_KIND_STRING = 1;
    /** {@code MetadataValue::Boolean} -- {@code "true"}/{@code "false"}. */
    int VALUE_KIND_BOOLEAN = 2;
    /** {@code MetadataValue::Other} -- arbitrary JSON text. */
    int VALUE_KIND_JSON = 3;

    @Delegate
    void call(Pointer context,
              Pointer keyPtr,   long keyLen,
              int kind,
              Pointer valuePtr, long valueLen);
}
