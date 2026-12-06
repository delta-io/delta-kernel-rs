package delta.io.unified.internal.ffi;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import jnr.ffi.Memory;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import delta.io.unified.internal.ffi.bindings.FrameEventFn;
import delta.io.unified.internal.ffi.bindings.LogEventFn;
import delta.io.unified.logging.KernelLogs;
import delta.io.unified.logging.Level;
import delta.io.unified.logging.LogEvent;

@Tag("native-only")
class KernelLogsImplTest {
    private static final FrameEventFn FRAME_CALLBACK = (type, span, name, length) -> {};

    @Test
    void registrationCoexistsWithFramesAndRejectsReplacement() {
        assertThrows(NullPointerException.class, () -> KernelLogs.bind(null));
        assertThrows(NullPointerException.class, () -> KernelLogs.bind(null, event -> {}));
        assertThrows(NullPointerException.class, () -> KernelLogs.bind(Level.INFO, null));
        assertThrows(IllegalArgumentException.class,
                () -> KernelLogs.bind(Level.UNRECOGNIZED, event -> {}));
        assertTrue(KernelLogs.bind(Level.TRACE, event -> {}));
        assertTrue(FfiRuntime.enableFrameReporting(FRAME_CALLBACK));
        assertFalse(KernelLogs.bind(event -> {}));
    }

    @Test
    void callbackCopiesUtf8FieldsAndUnsignedLine() {
        List<LogEvent> events = new ArrayList<>();
        LogEventFn callback = KernelLogsImpl.createCallback(events::add);
        Pointer message = memory("wé");
        Pointer target = memory("kernel::test");
        Pointer file = memory("source.rs");
        callback.call(1, message, 3, target, 12, -1, file, 9);
        message.putByte(0, (byte) 'x');
        assertEquals(new LogEvent(Level.WARN, "wé", "kernel::test", 4294967295L,
                "source.rs"), events.get(0));
        callback.call(0, null, 0, null, 0, 0, null, 0);
        assertEquals(new LogEvent(Level.ERROR, "", "", 0, ""), events.get(1));
    }

    @Test
    void truncatesOversizedSlicesAndReplacesSplitUtf8() {
        int limit = KernelLogsImpl.MAX_STRING_BYTES;
        byte[] bytes = new byte[limit + 1];
        Arrays.fill(bytes, (byte) 'a');
        bytes[limit - 1] = (byte) 0xc3;
        bytes[limit] = (byte) 0xa9;
        Pointer message = Memory.allocateDirect(Runtime.getSystemRuntime(), bytes.length);
        message.put(0, bytes, 0, bytes.length);
        List<LogEvent> events = new ArrayList<>();
        KernelLogsImpl.createCallback(events::add).call(
                1, message, bytes.length, memory("kernel"), 6, 42, null, 0);
        LogEvent event = events.get(0);
        assertEquals(Level.WARN, event.level());
        assertEquals("kernel", event.target());
        assertEquals(42, event.line());
        assertTrue(event.message().endsWith("�...<truncated from " + bytes.length + " bytes>"));
        assertTrue(event.message().length() < bytes.length + 100);
        assertTrue(KernelLogsImpl.decode(message, Long.MAX_VALUE)
                .endsWith("...<truncated from " + Long.MAX_VALUE + " bytes>"));
    }

    @Test
    void validatesLengthsBeforeReadingMemory() {
        assertEquals("", KernelLogsImpl.decode(null, 0));
        assertThrows(IllegalArgumentException.class, () -> KernelLogsImpl.decode(null, -1));
        assertThrows(NullPointerException.class, () -> KernelLogsImpl.decode(null, 1));
        assertEquals("�", KernelLogsImpl.decode(memory("é"), 1));
    }

    @Test
    void guardedCallbackContainsFailuresAndKeepsDelivering() {
        AtomicInteger count = new AtomicInteger();
        LogEventFn callback = KernelLogsImpl.createCallback(event -> {
            if (count.getAndIncrement() == 0) {
                throw new LinkageError("test-only broken logging sink");
            }
        });
        assertDoesNotThrow(() -> callback.call(1, null, 0, null, 0, 0, null, 0));
        assertDoesNotThrow(() -> callback.call(0, null, 0, null, 0, 0, null, 0));
        assertEquals(2, count.get());
    }

    private static Pointer memory(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        Pointer pointer = Memory.allocateDirect(Runtime.getSystemRuntime(), bytes.length);
        pointer.put(0, bytes, 0, bytes.length);
        return pointer;
    }
}
