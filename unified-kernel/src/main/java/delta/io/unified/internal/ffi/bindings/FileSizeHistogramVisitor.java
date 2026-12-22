package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the trampoline-flattened {@code visit_file_size_histogram} call.
 *
 * <p>The three arrays are kernel-owned and only valid while this callback executes. The caller
 * must copy their contents before returning.
 */
@FunctionalInterface
public interface FileSizeHistogramVisitor {

    @Delegate
    void call(
            Pointer context,
            Pointer sortedBinBoundaries,
            long sortedBinBoundariesLength,
            Pointer fileCounts,
            long fileCountsLength,
            Pointer totalBytes,
            long totalBytesLength);
}
