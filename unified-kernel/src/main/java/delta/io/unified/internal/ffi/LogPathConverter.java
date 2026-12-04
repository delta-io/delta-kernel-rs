package delta.io.unified.internal.ffi;

import delta.io.unified.FileMeta;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.List;

import delta.io.unified.internal.ffi.bindings.FfiLogPath;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.LogPathArray;

/** Packs log-file statuses into scope-owned generated FFI ABI structs. */
public final class LogPathConverter {
    private LogPathConverter() {}

    static void write(
            FfiScope scope,
            Runtime runtime,
            LogPathArray out,
            List<FileMeta> files) {
        out.ptr.set(pack(scope, runtime, files));
        out.len.set(files.size());
    }

    /** Copies a borrowed FFI log path into an independently owned {@link FileMeta}. */
    static FileMeta read(FfiLogPath file) {
        long size = file.size.longValue();
        if (Long.compareUnsigned(size, Long.MAX_VALUE) > 0) {
            throw new IllegalStateException(
                "FFI log path size exceeds Long.MAX_VALUE: " + Long.toUnsignedString(size));
        }
        return new FileMeta(
            FfiStrings.readUtf8(
                file.location.ptr.get(), file.location.len.longValue()),
            file.last_modified.longValue(),
            size);
    }

    /** Packs encoded file URLs and descriptors into an array owned by the supplied scope. */
    public static Pointer pack(
            FfiScope scope, Runtime runtime, List<FileMeta> files) {
        return FfiConverterUtils.packArray(scope, files, () -> new FfiLogPath(runtime),
            (row, file) -> {
                FfiConverterUtils.writeValueString(scope, row.location, file.location());
                row.last_modified.set(file.lastModified());
                row.size.set(file.size());
            });
    }
}
