package delta.io.unified.internal.ffi;

import java.util.Objects;
import java.util.OptionalInt;

/**
 * Limits for an owned multithreaded Tokio executor. Empty limits use Tokio's defaults.
 *
 * @param workerThreads positive worker-thread count, or empty for Tokio's default
 * @param maxBlockingThreads positive blocking-thread limit, or empty for Tokio's default
 */
public record MultithreadedExecutorConfig(
        OptionalInt workerThreads, OptionalInt maxBlockingThreads) {

    /** Validates that supplied limits are positive and neither optional is null. */
    public MultithreadedExecutorConfig {
        Objects.requireNonNull(workerThreads, "workerThreads");
        Objects.requireNonNull(maxBlockingThreads, "maxBlockingThreads");
        if (workerThreads.isPresent() && workerThreads.getAsInt() <= 0) {
            throw new IllegalArgumentException("workerThreads must be positive");
        }
        if (maxBlockingThreads.isPresent() && maxBlockingThreads.getAsInt() <= 0) {
            throw new IllegalArgumentException("maxBlockingThreads must be positive");
        }
    }
}
