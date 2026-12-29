package delta.io.unified.metrics;

import java.util.function.Consumer;

import delta.io.unified.internal.ffi.KernelMetricsImpl;

/** Process-wide access to structured Delta Kernel metric events. */
public final class KernelMetrics {
    private KernelMetrics() {}

    /**
     * Installs the process-wide metric event consumer once.
     * Consumer failures are ignored. Java lifecycle events run after releasing the snapshot lock.
     *
     * @throws IllegalStateException if a consumer is already installed
     */
    public static void bind(Consumer<MetricEvent> consumer) {
        KernelMetricsImpl.bind(consumer);
    }
}
