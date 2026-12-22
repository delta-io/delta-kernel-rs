package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.UpcallGuard;

import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import delta.io.unified.internal.ffi.bindings.MetadataPushVisitorFn;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.internal.ffi.bindings.MetadataMapVisitor;

final class MetadataVisitorReceiver implements MetadataPushVisitorFn {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Map<String, Object> metadata;
    private final DeltaKernelLib lib;
    private final Runtime runtime;
    private final UpcallGuard guard;

    MetadataVisitorReceiver(
            Map<String, Object> metadata, DeltaKernelLib lib, Runtime runtime, UpcallGuard guard) {
        this.metadata = metadata;
        this.lib = lib;
        this.runtime = runtime;
        this.guard = guard;
    }

    @Override
    public boolean call(Pointer context, Pointer metadataMap) {
        return guard.runWith(() -> pushAll(metadataMap), false);
    }

    private boolean pushAll(Pointer state) {
        for (Map.Entry<String, Object> entry : metadata.entrySet()) {
            if (!push(state, entry.getKey(), entry.getValue())) {
                return false;
            }
        }
        return true;
    }

    private boolean push(Pointer state, String key, Object value) {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer keyPtr = scope.allocUtf8(key);
            MetadataValue metadataValue = encode(value);
            ScopedPointer valuePtr = scope.allocUtf8OrEmpty(metadataValue.value());
            ErrorCallback error = new ErrorCallback(scope, runtime);
            ExternResultBool result = new ExternResultBool(runtime);
            guard.downcall(
                () -> lib.kernel_visit_metadata_value(
                    state, keyPtr.pointer(), keyPtr.size(), metadataValue.kind(),
                    valuePtr.pointer(), valuePtr.size(), error.allocators(), result),
                error);
            if (result.tag.intValue() != ExternResultBool.TAG_OK) {
                throw error.toException("visit metadata value");
            }
            return result.body.get() != 0;
        }
    }

    private static MetadataValue encode(Object value) {
        if (value instanceof Long number) {
            return new MetadataValue(
                MetadataMapVisitor.VALUE_KIND_NUMBER, Long.toString(number));
        }
        if (value instanceof String string) {
            return new MetadataValue(MetadataMapVisitor.VALUE_KIND_STRING, string);
        }
        if (value instanceof Boolean bool) {
            return new MetadataValue(
                MetadataMapVisitor.VALUE_KIND_BOOLEAN, Boolean.toString(bool));
        }
        return new MetadataValue(
            MetadataMapVisitor.VALUE_KIND_JSON,
            serialize(value));
    }

    private static String serialize(Object value) {
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException failure) {
            throw new IllegalArgumentException("Invalid kernel metadata JSON", failure);
        }
    }

    private record MetadataValue(int kind, String value) {}
}
