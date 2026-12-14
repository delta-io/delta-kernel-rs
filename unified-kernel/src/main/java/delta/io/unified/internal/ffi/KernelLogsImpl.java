package delta.io.unified.internal.ffi;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jnr.ffi.Pointer;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.LogEventFn;
import delta.io.unified.logging.LogEvent;
import delta.io.unified.logging.Level;

/** Native decoding and lifetime management for the process-wide log consumer. */
public final class KernelLogsImpl {
    private static final Logger LOGGER = LoggerFactory.getLogger(KernelLogsImpl.class);
    static final int MAX_STRING_BYTES = 1024 * 1024;

    // Native code retains a closure pointer; keep its Java owner alive for the library's lifetime.
    private static LogEventFn callback;

    private KernelLogsImpl() {}

    /** Installs and retains the guarded native callback. */
    public static synchronized boolean bind(Level maxLevel, Consumer<LogEvent> consumer) {
        Objects.requireNonNull(maxLevel, "maxLevel");
        Objects.requireNonNull(consumer, "consumer");
        if (maxLevel == Level.UNRECOGNIZED) {
            throw new IllegalArgumentException("Unrecognized kernel log level");
        }
        if (callback != null) {
            return false;
        }
        DeltaKernelLib lib = FfiRuntime.lib();
        callback = createCallback(consumer);
        if (!lib.kernel_enable_event_tracing(callback, maxLevel.discriminant())) {
            // The shim clears its callback slot before reporting failed installation.
            callback = null;
            return false;
        }
        return true;
    }

    static LogEventFn createCallback(Consumer<LogEvent> consumer) {
        Objects.requireNonNull(consumer, "consumer");
        return (level, message, messageLen, target, targetLen, line, file, fileLen) -> {
            try {
                consumer.accept(new LogEvent(
                        Level.fromDiscriminant(level),
                        decode(message, messageLen),
                        decode(target, targetLen),
                        Integer.toUnsignedLong(line),
                        decode(file, fileLen)));
            } catch (Throwable failure) {
                // Neither the consumer nor its fallback logger may unwind through native frames.
                try {
                    LOGGER.error("Failed to consume Delta Kernel log event", failure);
                } catch (Throwable ignored) {
                }
            }
        };
    }

    static String decode(Pointer pointer, long length) {
        if (length < 0) {
            throw new IllegalArgumentException("Invalid kernel log string length");
        }
        if (length == 0) {
            return "";
        }
        Objects.requireNonNull(pointer, "kernel log string");
        byte[] bytes = new byte[(int) Math.min(length, MAX_STRING_BYTES)];
        pointer.get(0, bytes, 0, bytes.length);
        String text = new String(bytes, StandardCharsets.UTF_8);
        return length > bytes.length ? text + "...<truncated from " + length + " bytes>" : text;
    }
}
