package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * FFI callback for the flattened {@code CCommit} shim ({@code CommitRequest} by value).
 *
 * <p>{@code metadata} and {@code protocol} values are not passed through -- only their presence
 * ({@code hasMetadata}/{@code hasProtocol}), which the callback rejects since kernel does not yet
 * support committing them. Return {@code null} on success. A non-null return is a
 * {@code Handle<ExclusiveRustString>} error (via {@code kernel_allocate_kernel_string}). Presence
 * flags: {@code 1} = present, {@code 0} = ignore associated value params.
 */
@FunctionalInterface
public interface CCommitFn {

    @Delegate
    Pointer call(
        Pointer tableIdPtr, long tableIdLen,
        int hasCommitInfo,
        long version, long timestamp,
        Pointer fileNamePtr, long fileNameLen,
        long fileSize, long fileModTs,
        int hasLatestBackfilled, long latestBackfilledVersion,
        int hasMetadata, int hasProtocol);
}
