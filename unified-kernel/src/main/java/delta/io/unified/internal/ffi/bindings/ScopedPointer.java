package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;

import java.nio.charset.StandardCharsets;

/**
 * FFI-backed typed view onto a region of native memory owned by a
 * {@link FfiScope}. Wraps a raw native pointer returned by
 * {@code Memory.allocateDirect} and enforces both spatial and temporal bounds:
 *
 * <ul>
 *   <li>Spatial: every accessor checks the {@code [offset, offset+width)}
 *       range against the recorded allocation size; out-of-bounds reads/writes
 *       throw {@link IndexOutOfBoundsException} instead of corrupting memory
 *       past the allocation, since the raw {@link Pointer} carries no size.</li>
 *   <li>Temporal: every accessor calls back into the owning
 *       {@link FfiScope} for a still-open + still-confined check.
 *       Use-after-close throws {@link IllegalStateException}; cross-thread
 *       access throws likewise.</li>
 * </ul>
 *
 * <p>FFI-side backend code reads {@link #pointer()} when it needs the raw
 * {@link Pointer} for FFI calls.
 *
 * <p>Multi-byte accessors use native byte order (matches the kernel's C ABI).
 */
public final class ScopedPointer {

    private final FfiScope scope;
    private final Pointer ptr;
    private final long size;

    ScopedPointer(FfiScope scope, Pointer ptr, long size) {
        this.scope = scope;
        this.ptr = ptr;
        this.size = size;
    }

    /**
     * @return the raw {@link Pointer} for use at the FFI boundary
     *     (e.g. as the first argument to a {@code @Delegate}-bound call).
     *     Equivalent to {@link #address} but typed; prefer this when handing
     *     to FFI.
     * @throws IllegalStateException if the owning scope is closed.
     */
    public Pointer pointer() {
        scope.checkConfinement();
        scope.checkOpen();
        return ptr;
    }

    /**
     * @return the raw native address. Prefer the bounds-checked accessors;
     *     this is for FFI-boundary code that needs to hand the address to the
     *     binding layer.
     * @throws IllegalStateException if the owning scope is closed.
     */
    public long address() {
        scope.checkConfinement();
        scope.checkOpen();
        return ptr.address();
    }

    /**
     * @return the spatial bound, in bytes. Accessors reject offsets outside
     *     {@code [0, size())}.
     */
    public long size() {
        return size;
    }

    // === Read primitives ====================================================

    /**
     * @throws IndexOutOfBoundsException if the access falls outside {@code [0, size())}.
     * @throws IllegalStateException if the owning scope is closed.
     */
    public byte getByte(long offset) {
        guard(offset, 1);
        return ptr.getByte(offset);
    }

    /** @see #getByte */
    public int getInt(long offset) {
        guard(offset, 4);
        return ptr.getInt(offset);
    }

    /** @see #getByte */
    public long getLong(long offset) {
        guard(offset, 8);
        return ptr.getLong(offset);
    }

    /**
     * Read a native pointer-sized value (8 bytes on 64-bit platforms) as a
     * {@code long}.
     */
    public long getAddress(long offset) {
        guard(offset, 8);
        return ptr.getAddress(offset);
    }

    /**
     * Copy {@code length} bytes starting at {@code offset} into {@code dst}.
     * @see #getByte
     */
    public void getBytes(long offset, byte[] dst, int dstOffset, int length) {
        guard(offset, length);
        ptr.get(offset, dst, dstOffset, length);
    }

    /** Decode {@code length} bytes starting at {@code offset} as UTF-8. */
    public String getUtf8(long offset, int length) {
        if (length <= 0) {
            return "";
        }
        byte[] bytes = new byte[length];
        getBytes(offset, bytes, 0, length);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    // === Write primitives ===================================================

    /** @see #getByte */
    public void putByte(long offset, byte value) {
        guard(offset, 1);
        ptr.putByte(offset, value);
    }

    /** @see #getByte */
    public void putInt(long offset, int value) {
        guard(offset, 4);
        ptr.putInt(offset, value);
    }

    /** @see #getByte */
    public void putLong(long offset, long value) {
        guard(offset, 8);
        ptr.putLong(offset, value);
    }

    /** Symmetric counterpart to {@link #getAddress}. */
    public void putAddress(long offset, long address) {
        guard(offset, 8);
        ptr.putAddress(offset, address);
    }

    /**
     * Copy {@code length} bytes from {@code src} into this pointer at
     * {@code offset}.
     * @see #getByte
     */
    public void putBytes(long offset, byte[] src, int srcOffset, int length) {
        guard(offset, length);
        ptr.put(offset, src, srcOffset, length);
    }

    /**
     * Bounds + lifetime guard. Inlined into every accessor; the JIT specialises
     * away the constant {@code width} and the branch on {@code length < 0}
     * for typical primitive widths.
     */
    private void guard(long offset, long width) {
        scope.checkConfinement();
        scope.checkOpen();
        if (width < 0) {
            throw new IndexOutOfBoundsException(
                "negative width: " + width);
        }
        if (offset < 0 || offset > size - width) {
            throw new IndexOutOfBoundsException(
                "access [" + offset + ", " + (offset + width)
                    + ") out of bounds for size " + size);
        }
    }
}
