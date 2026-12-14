package delta.io.unified.internal.ffi;

import java.util.Objects;
import java.util.OptionalLong;

import jnr.ffi.Pointer;

import delta.io.unified.CommitAt;
import delta.io.unified.HistoryCommitType;
import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.bindings.ExternResultFfiCommitAt;
import delta.io.unified.internal.ffi.bindings.ExternResultVersion;
import delta.io.unified.internal.ffi.bindings.FfiScope;

/** History downcalls decode errors while their engine is borrowed. */
public final class HistoryFFI {
    private HistoryFFI() {}

    public static long getEarliestCommit(Engine engine, String logRootUrl,
            OptionalLong earliestRatified, HistoryCommitType commitType) {
        Objects.requireNonNull(logRootUrl, "logRootUrl");
        Objects.requireNonNull(earliestRatified, "earliestRatifiedCommitVersion");
        int tag = tag(commitType);
        if (earliestRatified.isPresent() && earliestRatified.getAsLong() < 0) {
            throw new IllegalArgumentException("earliest ratified version must be non-negative");
        }
        EngineImpl impl = (EngineImpl) Objects.requireNonNull(engine, "engine");
        return impl.withMaterializedHandle(logRootUrl, handle -> {
            try (FfiScope scope = FfiScope.confined()) {
                var root = scope.allocUtf8(logRootUrl);
                var result = new ExternResultVersion(FfiRuntime.runtime());
                FfiRuntime.lib().kernel_get_earliest_commit(handle, root.pointer(), root.size(),
                    earliestRatified.isPresent() ? 1 : 0, earliestRatified.orElse(0), tag, result);
                return KernelErrors.unwrapEngineResult("get_earliest_commit", impl, result);
            }
        });
    }

    static CommitAt atTimestamp(Pointer snapshot, Pointer engineHandle, EngineImpl engine,
            long timestamp, HistoryCommitType commitType, boolean firstAfter) {
        var result = new ExternResultFfiCommitAt(FfiRuntime.runtime());
        int tag = tag(commitType);
        String operation = firstAfter ? "first_version_after" : "latest_version_as_of";
        if (firstAfter) {
            FfiRuntime.lib().kernel_first_version_after(
                snapshot, engineHandle, timestamp, tag, result);
        } else {
            FfiRuntime.lib().kernel_latest_version_as_of(
                snapshot, engineHandle, timestamp, tag, result);
        }
        var commit = KernelErrors.unwrapEngineResult(operation, engine, result);
        return new CommitAt(commit.version(), commit.timestamp());
    }

    private static int tag(HistoryCommitType type) {
        return switch (Objects.requireNonNull(type, "commitType")) {
            case PUBLISHED -> 0;
            case RECREATABLE -> 1;
        };
    }
}
