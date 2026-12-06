package delta.io.unified.internal.ffi;

import delta.io.unified.DeletionVectorDescriptor.StorageType;

/**
 * Translation between the Delta protocol's single-character DV storage-type codes
 * and the integer discriminants
 * that the kernel's {@code KernelDvStorageType} FFI enum expects on
 * {@code dv_descriptor_new}.
 *
 * <p>The kernel side is defined in {@code ffi/src/transaction/deletion_vector.rs}:
 * <pre>
 * #[repr(C)]
 * pub enum KernelDvStorageType {
 *     PersistedRelative = 0,  // 'u'
 *     Inline = 1,             // 'i'
 *     PersistedAbsolute = 2,  // 'p'
 * }
 * </pre>
 */
public final class DvFfiCodes {

    public static final int STORAGE_TYPE_PERSISTED_RELATIVE = 0;
    public static final int STORAGE_TYPE_INLINE = 1;
    public static final int STORAGE_TYPE_PERSISTED_ABSOLUTE = 2;

    private DvFfiCodes() {}

    /**
     * Translate a Delta protocol storage-type code to the
     * kernel's {@code KernelDvStorageType} integer discriminant.
     *
     * @param storageType the single-character Delta protocol storage-type code; must be one of
     *                    {@code "u"}, {@code "i"}, or {@code "p"}.
     * @throws IllegalArgumentException for any other input, including {@code null}.
     */
    public static int toKernelStorageType(String storageType) {
        if (storageType == null) {
            throw new IllegalArgumentException("storageType must not be null");
        }
        return StorageType.fromProtocolCode(storageType)
            .orElseThrow(() -> new IllegalArgumentException(
                "Unknown DV storage type code: '" + storageType + "' (expected 'u', 'i', or 'p')"))
            .ffiCode();
    }
}
