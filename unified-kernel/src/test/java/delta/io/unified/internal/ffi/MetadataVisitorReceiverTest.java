package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.FfiStrings;
import delta.io.unified.internal.ffi.UpcallGuard;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;


import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import org.junit.jupiter.api.Tag;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Tag("native-only")
class MetadataVisitorReceiverTest {

    @Test
    void dispatchesKindTaggedUtf8Values() {
        Runtime runtime = Runtime.getSystemRuntime();
        List<String> calls = new ArrayList<>();
        DeltaKernelLib lib = recordingLib(calls, null);
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("long", 7L);
        metadata.put("string", "value");
        metadata.put("boolean", true);
        metadata.put("double", 1.25D);
        metadata.put("null", null);
        metadata.put("array", List.of("a", "b"));
        metadata.put(
            "object", Map.of("nested", "value"));
        UpcallGuard guard = new UpcallGuard();
        MetadataVisitorReceiver receiver =
            new MetadataVisitorReceiver(metadata, lib, runtime, guard);

        assertTrue(receiver.call(null, Pointer.wrap(runtime, 1L)));
        assertEquals(
            List.of(
                "0:long=7",
                "1:string=value",
                "2:boolean=true",
                "3:double=1.25",
                "3:null=null",
                "3:array=[\"a\",\"b\"]",
                "3:object={\"nested\":\"value\"}"),
            calls);
    }

    @Test
    void dispatchesEmptyStringValue() {
        Runtime runtime = Runtime.getSystemRuntime();
        List<String> calls = new ArrayList<>();
        UpcallGuard guard = new UpcallGuard();
        MetadataVisitorReceiver receiver =
            new MetadataVisitorReceiver(
                Map.of("empty", ""), recordingLib(calls, null), runtime, guard);

        assertTrue(receiver.call(null, Pointer.wrap(runtime, 1L)));
        guard.rethrowIfPresent("visit metadata");
        assertEquals(List.of("1:empty="), calls);
    }

    @Test
    void capturesInsertionExceptionsAndReturnsFalse() {
        Runtime runtime = Runtime.getSystemRuntime();
        IllegalStateException expected = new IllegalStateException("metadata failed");
        UpcallGuard guard = new UpcallGuard();
        MetadataVisitorReceiver receiver =
            new MetadataVisitorReceiver(
                Map.of("key", "value"), recordingLib(new ArrayList<>(), expected), runtime, guard);

        assertFalse(receiver.call(null, Pointer.wrap(runtime, 1L)));
        IllegalStateException actual =
            assertThrows(
                IllegalStateException.class,
                () -> guard.rethrowIfPresent("visit metadata"));
        assertSame(expected, actual);
    }

    private static DeltaKernelLib recordingLib(List<String> calls, RuntimeException failure) {
        return (DeltaKernelLib)
            Proxy.newProxyInstance(
                DeltaKernelLib.class.getClassLoader(),
                new Class<?>[] {DeltaKernelLib.class},
                (proxy, method, args) -> {
                    if (!method.getName().equals("kernel_visit_metadata_value")) {
                        throw new UnsupportedOperationException(method.getName());
                    }
                    if (failure != null) {
                        throw failure;
                    }
                    String key = FfiStrings.readUtf8((Pointer) args[1], (Long) args[2]);
                    int kind = (Integer) args[3];
                    String value = FfiStrings.readUtf8((Pointer) args[4], (Long) args[5]);
                    calls.add(kind + ":" + key + "=" + value);
                    ExternResultBool result = (ExternResultBool) args[args.length - 1];
                    result.tag.set(ExternResultBool.TAG_OK);
                    result.body.set(1L);
                    return null;
                });
    }
}
