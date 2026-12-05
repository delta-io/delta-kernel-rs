package delta.io.unified.internal.ffi;

import delta.io.unified.FileMeta;
import delta.io.unified.LogSegment;
import delta.io.unified.internal.ffi.bindings.FfiLogPath;
import delta.io.unified.internal.ffi.bindings.FfiLogSegment;
import delta.io.unified.internal.ffi.bindings.FfiSliceFfiLogPath;
import delta.io.unified.internal.ffi.bindings.LogSegmentVisitor;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import jnr.ffi.Pointer;

/** Copies a complete borrowed segment before returning from the native callback. */
final class LogSegmentFFI {
    private LogSegmentFFI() {}

    static LogSegment read(Pointer snapshot) {
        return read(snapshot, LogSegmentFFI::copy);
    }

    // Visible for testing conversion failures inside the guarded native callback.
    static <T> T read(Pointer snapshot, Function<FfiLogSegment, T> convert) {
        List<T> result = new ArrayList<>(1);
        try (UpcallGuard guard = new UpcallGuard()) {
            LogSegmentVisitor visitor = (context, pointer) -> guard.run(() -> {
                FfiLogSegment segment = FfiConverterUtils.readStruct(
                    new FfiLogSegment(FfiRuntime.runtime()), pointer);
                result.add(convert.apply(segment));
            });
            guard.invoke("snapshot_log_segment", () ->
                FfiRuntime.lib().snapshot_log_segment(snapshot, null, visitor), visitor);
            if (result.size() != 1) {
                throw new IllegalStateException("log-segment export did not deliver one segment");
            }
            return result.get(0);
        }
    }

    // Package-visible so decoder tests can supply fields not produced by current Rust listing.
    static LogSegment copy(FfiLogSegment segment) {
        return new LogSegment(
            FfiConverterUtils.readString(segment.log_root),
            segment.end_version.get(),
            FfiConverterUtils.readOptionalUnsignedLong(segment.checkpoint_version),
            files(segment.commit_files),
            files(segment.compaction_files),
            files(segment.checkpoint_files),
            optionalFile(segment.latest_commit_file.get()),
            optionalFile(segment.latest_crc_file.get()),
            FfiConverterUtils.readOptionalUnsignedLong(segment.max_published_version));
    }

    private static List<FileMeta> files(FfiSliceFfiLogPath files) {
        return FfiConverterUtils.readArray(files.ptr.get(), files.len.get(),
            () -> new FfiLogPath(FfiRuntime.runtime()), LogPathConverter::read);
    }

    private static Optional<FileMeta> optionalFile(Pointer pointer) {
        return Optional.ofNullable(pointer).map(value -> LogPathConverter.read(
            FfiConverterUtils.readStruct(new FfiLogPath(FfiRuntime.runtime()), value)));
    }
}
