package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** Flattened kernel log event; every pointer is borrowed until the callback returns. */
@FunctionalInterface
public interface LogEventFn {
    /**
     * Receives native Level, UTF-8 slices, and an unsigned source line (0 = unknown).
     * A zero-length slice's pointer may be null or dangling and must not be read.
     */
    @Delegate
    void call(int level, Pointer message, long messageLen, Pointer target, long targetLen,
              int line, Pointer file, long fileLen);
}
