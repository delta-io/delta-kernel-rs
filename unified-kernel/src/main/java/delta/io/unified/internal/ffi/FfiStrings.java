package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;

import java.nio.charset.StandardCharsets;

/** Reads kernel-supplied {@code (ptr, len)} byte slices into Java strings. */
public final class FfiStrings {

    private FfiStrings() {}

    /**
     * Copy a UTF-8 byte slice into a String. A null pointer or non-positive length
     * yields an empty string rather than throwing, because that is how the kernel
     * represents an absent optional string.
     */
    public static String readUtf8(Pointer ptr, long len) {
        if (ptr == null || len <= 0) {
            return "";
        }
        byte[] bytes = new byte[(int) len];
        ptr.get(0, bytes, 0, bytes.length);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
