package delta.io.unified;

/**
 * Selects what partition-value representation the kernel emits in scan metadata, for
 * {@link ScanBuilder#withPartitionValues(PartitionValuesOptions)}.
 *
 * <p>Maps to the kernel's {@code FfiPartitionValuesOptions}. {@link #STRING_MAP_ONLY}
 * is the kernel default.
 */
public enum PartitionValuesOptions {

    /** Emit only the raw {@code partitionValues} string map. The kernel default. */
    STRING_MAP_ONLY(0),

    /** Also emit the typed {@code partitionValues_parsed} struct. */
    WITH_STRUCT(1);

    private final int ffiCode;

    private PartitionValuesOptions(int ffiCode) {
        this.ffiCode = ffiCode;
    }

    /**
     * @return the {@code FfiPartitionValuesOptions} discriminant for this option.
     *     Declared explicitly rather than derived from {@link #ordinal()} so reordering
     *     or inserting a constant cannot silently change the value sent over FFI.
     */
    public int ffiCode() {
        return ffiCode;
    }
}
