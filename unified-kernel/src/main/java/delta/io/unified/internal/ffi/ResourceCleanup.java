package delta.io.unified.internal.ffi;

import java.util.function.Supplier;

/** Shared helpers for preserving a primary failure while releasing an owned resource. */
public final class ResourceCleanup {

    private ResourceCleanup() {}

    public static void closeSuppressing(AutoCloseable resource, Throwable primary) {
        if (resource == null) {
            return;
        }
        try {
            resource.close();
        } catch (Throwable cleanup) {
            if (cleanup != primary) {
                primary.addSuppressed(cleanup);
            }
        }
    }

    /**
     * Transfer {@code owner} to a wrapper only after the wrapper is fully constructed.
     * Construction failure leaves ownership here, so this method closes the resource while
     * preserving the construction failure as the primary exception.
     */
    public static <T> T wrapOwned(AutoCloseable owner, Supplier<T> wrapper) {
        try {
            return wrapper.get();
        } catch (RuntimeException | Error failure) {
            closeSuppressing(owner, failure);
            throw failure;
        }
    }
}
