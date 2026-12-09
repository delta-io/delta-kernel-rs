package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** FFI callback for synchronous Rust call-frame lifecycle events. */
@FunctionalInterface
public interface FrameEventFn {

    /**
     * @param eventType 0 for OPEN and 1 for CLOSE
     * @param spanId tracing span identifier, reusable after a matching CLOSE
     * @param namePtr borrowed UTF-8 name bytes for OPEN, null for CLOSE
     * @param nameLen name length for OPEN, zero for CLOSE
     */
    @Delegate
    void call(int eventType, long spanId, Pointer namePtr, long nameLen);
}
