package delta.io.unified.logging;

import java.util.function.Consumer;

import delta.io.unified.internal.ffi.KernelLogsImpl;

/** Process-wide access to Delta Kernel log events. */
public final class KernelLogs {
    private KernelLogs() {}

    /**
     * Installs a consumer for WARN and ERROR events on their emitting threads, including native
     * worker threads. Calls may overlap, so the consumer must be thread-safe. It remains reachable
     * for the native library's lifetime; failures are contained at the callback boundary.
     * Text is copied before delivery, with a truncation marker for slices over 1 MiB and replacement
     * characters for malformed UTF-8.
     *
     * @param consumer receiver of copied diagnostics; must not be null
     * @return true on installation, false if already installed or rejected by the kernel
     */
    public static boolean bind(Consumer<LogEvent> consumer) {
        return bind(Level.WARN, consumer);
    }

    /**
     * Installs a consumer for events at or above the requested severity. Rust filters before
     * formatting or copying text. For example, WARN includes ERROR and WARN, but excludes INFO.
     * Delivery, copying, and lifetime follow {@link #bind(Consumer)}. The threshold is fixed for
     * this process-wide subscription; changing a downstream logger does not change it.
     *
     * @param maxLevel most verbose severity to receive; must be recognized and not null
     * @param consumer receiver of copied diagnostics; must not be null
     * @return true on installation, false if already installed or rejected by the kernel
     */
    public static boolean bind(Level maxLevel, Consumer<LogEvent> consumer) {
        return KernelLogsImpl.bind(maxLevel, consumer);
    }
}
