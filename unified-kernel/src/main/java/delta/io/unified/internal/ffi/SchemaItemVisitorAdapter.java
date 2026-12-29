package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.UpcallGuard;

import java.util.Map;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultUsize;
import delta.io.unified.internal.ffi.bindings.MetadataPushVisitorFn;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.internal.schema.SchemaItemVisitor;

public final class SchemaItemVisitorAdapter implements SchemaItemVisitor {
    private final Pointer state;
    private final Runtime runtime;
    private final DeltaKernelLib lib;
    private final UpcallGuard guard;

    public SchemaItemVisitorAdapter(Pointer state) {
        this(state, FfiRuntime.runtime(), FfiRuntime.lib(), new UpcallGuard());
    }

    public SchemaItemVisitorAdapter(Pointer state, UpcallGuard guard) {
        this(state, FfiRuntime.runtime(), FfiRuntime.lib(), guard);
    }

    public SchemaItemVisitorAdapter(Pointer state, Runtime runtime, DeltaKernelLib lib, UpcallGuard guard) {
        this.state = state;
        this.runtime = runtime;
        this.lib = lib;
        this.guard = guard;
    }

    @Override public long visitString(
            String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_STRING);
    }
    @Override public long visitLong(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_LONG);
    }
    @Override public long visitInteger(
            String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_INTEGER);
    }
    @Override public long visitShort(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_SHORT);
    }
    @Override public long visitByte(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_BYTE);
    }
    @Override public long visitFloat(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_FLOAT);
    }
    @Override public long visitDouble(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_DOUBLE);
    }
    @Override public long visitBoolean(
            String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_BOOLEAN);
    }
    @Override public long visitBinary(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_BINARY);
    }
    @Override public long visitDate(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_DATE);
    }
    @Override public long visitTimestamp(
            String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_TIMESTAMP);
    }
    @Override public long visitTimestampNtz(
            String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_TIMESTAMP_NTZ);
    }
    @Override public long visitIntervalYearMonth(
            String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_INTERVAL_YEAR_MONTH);
    }
    @Override public long visitIntervalDayTime(
            String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_INTERVAL_DAY_TIME);
    }
    @Override public long visitVoid(String name, boolean nullable, Map<String, Object> metadata) {
        return primitive(name, nullable, metadata, SchemaKinds.KIND_VOID);
    }

    @Override
    public long visitGeometry(
            String name, boolean nullable, String crs, Map<String, Object> metadata) {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer namePointer = scope.allocUtf8(name);
            ScopedPointer crsPointer = scope.allocUtf8(crs);
            return invoke(scope, metadata, "visit_field_geometry", (visitor, error, result) ->
                lib.kernel_visit_field_geometry(
                    state, namePointer.pointer(), namePointer.size(),
                    crsPointer.pointer(), crsPointer.size(), nullable,
                    visitor, null, error.allocators(), result));
        }
    }

    @Override
    public long visitGeography(
            String name,
            boolean nullable,
            String crs,
            String algorithm,
            Map<String, Object> metadata) {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer namePointer = scope.allocUtf8(name);
            ScopedPointer crsPointer = scope.allocUtf8(crs);
            ScopedPointer algorithmPointer = scope.allocUtf8(algorithm);
            return invoke(scope, metadata, "visit_field_geography", (visitor, error, result) ->
                lib.kernel_visit_field_geography(
                    state, namePointer.pointer(), namePointer.size(),
                    crsPointer.pointer(), crsPointer.size(),
                    algorithmPointer.pointer(), algorithmPointer.size(), nullable,
                    visitor, null, error.allocators(), result));
        }
    }

    @Override public long visitDecimal(
            String name,
            byte precision,
            byte scale,
            boolean nullable,
            Map<String, Object> fieldMetadata) {
        return field(
            name,
            fieldMetadata,
            "visit_field_decimal",
            (namePtr, metadata, error, result) -> lib.kernel_visit_field_decimal(
                state, namePtr.pointer(), namePtr.size(), precision, scale, nullable,
                metadata, null, error.allocators(), result));
    }

    @Override public long visitStruct(
            String name, long[] fieldIds, boolean nullable, Map<String, Object> metadata) {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer namePointer =
                name.isEmpty() ? scope.alloc(1) : scope.allocUtf8(name);
            long nameLength = name.isEmpty() ? 0 : namePointer.size();
            ScopedPointer values = fieldIds.length == 0
                ? scope.alloc(1) : scope.alloc((long) fieldIds.length * Long.BYTES);
            for (int i = 0; i < fieldIds.length; i++) {
                values.pointer().putLong((long) i * Long.BYTES, fieldIds[i]);
            }
            return invoke(scope, metadata, "visit_field_struct", (visitor, error, result) ->
                lib.kernel_visit_field_struct(state, namePointer.pointer(), nameLength,
                    values.pointer(), fieldIds.length, nullable, visitor, null,
                    error.allocators(), result));
        }
    }

    @Override public long visitArray(
            String name, long elementTypeId, boolean nullable, Map<String, Object> metadata) {
        return field(name, metadata, "visit_field_array", (namePtr, visitor, error, result) ->
            lib.kernel_visit_field_array(
                state, namePtr.pointer(), namePtr.size(), elementTypeId, nullable,
                visitor, null, error.allocators(), result));
    }
    @Override public long visitMap(
            String name,
            long keyTypeId,
            long valueTypeId,
            boolean nullable,
            Map<String, Object> metadata) {
        return field(name, metadata, "visit_field_map", (namePtr, visitor, error, result) ->
            lib.kernel_visit_field_map(
                state, namePtr.pointer(), namePtr.size(), keyTypeId, valueTypeId, nullable,
                visitor, null, error.allocators(), result));
    }
    @Override public long visitVariant(
            String name,
            long variantStructId,
            boolean nullable,
            Map<String, Object> metadata) {
        return field(name, metadata, "visit_field_variant", (namePtr, visitor, error, result) ->
            lib.kernel_visit_field_variant(
                state, namePtr.pointer(), namePtr.size(), variantStructId, nullable,
                visitor, null, error.allocators(), result));
    }

    private long primitive(
            String name, boolean nullable, Map<String, Object> metadata, int kind) {
        return field(name, metadata, "visit_field_primitive", (namePtr, visitor, error, result) ->
            lib.kernel_visit_field_primitive(
                state, kind, namePtr.pointer(), namePtr.size(), nullable,
                visitor, null, error.allocators(), result));
    }

    private long field(
            String name, Map<String, Object> metadata, String operation, FieldCall call) {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer namePointer = scope.allocUtf8(name);
            return invoke(scope, metadata, operation, (visitor, error, result) ->
                call.call(namePointer, visitor, error, result));
        }
    }

    private long invoke(
            FfiScope scope,
            Map<String, Object> metadata,
            String operation,
            ScopedFieldCall call) {
        MetadataPushVisitorFn visitor = metadata.isEmpty()
            ? null
            : new MetadataVisitorReceiver(metadata, lib, runtime, guard);
        ErrorCallback error = new ErrorCallback(scope, runtime);
        ExternResultUsize result = new ExternResultUsize(runtime);
        guard.downcall(() -> call.call(visitor, error, result), visitor, error);
        if (result.tag.intValue() != ExternResultUsize.TAG_OK) {
            throw error.toException(operation);
        }
        return result.body.get();
    }

    @FunctionalInterface
    private interface FieldCall {
        void call(ScopedPointer name, MetadataPushVisitorFn metadata,
                  ErrorCallback error, ExternResultUsize result);
    }

    @FunctionalInterface
    private interface ScopedFieldCall {
        void call(MetadataPushVisitorFn metadata, ErrorCallback error,
                  ExternResultUsize result);
    }
}
