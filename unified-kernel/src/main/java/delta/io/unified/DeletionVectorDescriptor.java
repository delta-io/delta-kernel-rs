package delta.io.unified;

import java.util.Optional;

/** Kernel deletion-vector descriptor. Kernel construction validates the protocol fields. */
public record DeletionVectorDescriptor(StorageType storageType, String pathOrInlineDv,
        Optional<Integer> offset, int sizeInBytes, long cardinality) {
    public enum StorageType {
        PERSISTED_RELATIVE(0), INLINE(1), PERSISTED_ABSOLUTE(2);
        private final int ffiCode;
        StorageType(int ffiCode) {
            this.ffiCode = ffiCode;
        }
        public int ffiCode() { return ffiCode; }

        /** Returns the supported storage type, or empty for an unknown protocol code. */
        public static Optional<StorageType> fromProtocolCode(String code) {
            if (code == null) {
                return Optional.empty();
            }
            return switch (code) {
                case "u" -> Optional.of(PERSISTED_RELATIVE);
                case "i" -> Optional.of(INLINE);
                case "p" -> Optional.of(PERSISTED_ABSOLUTE);
                default -> Optional.empty();
            };
        }
    }
}
