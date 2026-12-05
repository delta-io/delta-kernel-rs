package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

import delta.io.unified.internal.ffi.bindings.FfiCheckpointNonFileActionArray;
import delta.io.unified.internal.ffi.bindings.FfiDomainMetadataArray;
import delta.io.unified.internal.ffi.bindings.FfiNullableStringMapEntry;
import delta.io.unified.internal.ffi.bindings.FfiSliceFfiNullableStringMapEntry;
import delta.io.unified.internal.ffi.bindings.FfiSetTransactionArray;
import delta.io.unified.internal.ffi.bindings.FfiSidecarArray;
import delta.io.unified.internal.ffi.bindings.FfiStringArray;
import delta.io.unified.internal.ffi.bindings.FfiStringMap;
import delta.io.unified.internal.ffi.bindings.FfiStringMapEntry;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.internal.ffi.bindings.KernelI64Slice;
import delta.io.unified.internal.ffi.bindings.KernelStringSlice;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiStringArray;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiStringMap;
import delta.io.unified.internal.ffi.bindings.OptionalValueKernelStringSlice;
import delta.io.unified.internal.ffi.bindings.OptionalValuei64;
import delta.io.unified.internal.ffi.bindings.OptionalValueu64;

/** Shared writers for scope-owned generated ABI values. */
final class FfiConverterUtils {
    static final int OPTIONAL_SOME = 0;
    static final int OPTIONAL_NONE = 1;

    private FfiConverterUtils() {}

    static boolean isSome(int tag) {
        if (tag != OPTIONAL_SOME && tag != OPTIONAL_NONE) {
            throw new IllegalArgumentException("invalid native optional tag: " + tag);
        }
        return tag == OPTIONAL_SOME;
    }

    static String readString(KernelStringSlice value) {
        int length = Math.toIntExact(value.len.get());
        if (length < 0 || (length > 0 && value.ptr.get() == null)) {
            throw new IllegalArgumentException("invalid native string slice");
        }
        return FfiStrings.readUtf8(value.ptr.get(), length);
    }

    static Optional<String> readOptionalString(OptionalValueKernelStringSlice value) {
        return isSome(value.tag.get()) ? Optional.of(readString(value.some)) : Optional.empty();
    }

    static OptionalLong readOptionalLong(OptionalValuei64 value) {
        return isSome(value.tag.get()) ? OptionalLong.of(value.some.get()) : OptionalLong.empty();
    }

    static OptionalLong readOptionalUnsignedLong(OptionalValueu64 value) {
        if (!isSome(value.tag.get())) {
            return OptionalLong.empty();
        }
        long result = value.some.get();
        if (result < 0) {
            throw new IllegalArgumentException("native unsigned value exceeds Java long");
        }
        return OptionalLong.of(result);
    }

    static <T extends Struct, R> List<R> readArray(
            Pointer pointer, long length, Supplier<T> factory, Function<T, R> read) {
        int count = Math.toIntExact(length);
        if (count < 0 || (count > 0 && pointer == null)) {
            throw new IllegalArgumentException("invalid native array slice");
        }
        List<R> result = new ArrayList<>(count);
        int stride = Struct.size(factory.get());
        for (int index = 0; index < count; index++) {
            result.add(read.apply(view(factory.get(), pointer, index, stride)));
        }
        return result;
    }

    static <T extends Struct> T readStruct(T value, Pointer pointer) {
        value.useMemory(Objects.requireNonNull(pointer, "native record"));
        return value;
    }

    static List<String> readStrings(FfiStringArray value) {
        return readArray(value.ptr.get(), value.len.get(),
            () -> new KernelStringSlice(value.getRuntime()), FfiConverterUtils::readString);
    }

    static Map<String, String> readMap(FfiStringMap value) {
        return readMap(value.getRuntime(), value.ptr.get(), value.len.get());
    }

    static Map<String, String> readMap(Runtime runtime, Pointer pointer, long length) {
        Map<String, String> result = new LinkedHashMap<>();
        readArray(pointer, length, () -> new FfiStringMapEntry(runtime), row -> {
            result.put(readString(row.key), readString(row.value));
            return row;
        });
        return result;
    }

    static Optional<Map<String, String>> readOptionalMap(OptionalValueFfiStringMap value) {
        return isSome(value.tag.get()) ? Optional.of(readMap(value.some)) : Optional.empty();
    }

    static long[] readLongs(KernelI64Slice value) {
        int length = Math.toIntExact(value.len.get());
        if (length < 0 || (length > 0 && value.ptr.get() == null)) {
            throw new IllegalArgumentException("invalid native long slice");
        }
        long[] result = new long[length];
        if (length > 0) {
            value.ptr.get().get(0, result, 0, length);
        }
        return result;
    }

    static void writeOptionalStrings(
            FfiScope scope,
            Runtime runtime,
            OptionalValueFfiStringArray out,
            boolean present,
            Set<String> values) {
        out.tag.set(present ? OPTIONAL_SOME : OPTIONAL_NONE);
        if (!present) {
            return;
        }
        List<String> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        writeStrings(scope, runtime, out.some, sorted);
    }

    static void writeStrings(
            FfiScope scope,
            Runtime runtime,
            FfiStringArray out,
            List<String> values) {
        Pointer memory = packArray(scope, values, () -> new KernelStringSlice(runtime),
            (row, value) -> writeValueString(scope, row, value));
        writeArray(out, memory, values.size());
    }

    static void writeOptionalMap(
            FfiScope scope,
            Runtime runtime,
            OptionalValueFfiStringMap out,
            Optional<Map<String, String>> values) {
        out.tag.set(values.isPresent() ? OPTIONAL_SOME : OPTIONAL_NONE);
        if (values.isPresent()) {
            writeMap(scope, runtime, out.some, values.get());
        }
    }

    static void writeMap(
            FfiScope scope,
            Runtime runtime,
            FfiStringMap out,
            Map<String, String> values) {
        writeArray(out, writeMap(scope, runtime, values), values.size());
    }

    static Pointer writeMap(FfiScope scope, Runtime runtime, Map<String, String> values) {
        if (values.isEmpty()) {
            return null;
        }
        int stride = Struct.size(new FfiStringMapEntry(runtime));
        Pointer memory = allocateArray(scope, values.size(), stride);
        int index = 0;
        for (var entry : values.entrySet()) {
            FfiStringMapEntry row = view(new FfiStringMapEntry(runtime), memory, index++, stride);
            writeValueString(scope, row.key, entry.getKey());
            writeValueString(scope, row.value, entry.getValue());
        }
        return memory;
    }

    static FfiSliceFfiNullableStringMapEntry writeNullableMap(
            FfiScope scope, Runtime runtime, Map<String, String> values) {
        var entries = new ArrayList<>(Objects.requireNonNull(values, "metrics").entrySet());
        Pointer memory = packArray(scope, entries, () -> new FfiNullableStringMapEntry(runtime),
            (row, entry) -> {
                writeValueString(scope, row.key,
                    Objects.requireNonNull(entry.getKey(), "metric name"));
                writeOptionalString(scope, row.value, Optional.ofNullable(entry.getValue()));
            });
        var out = new FfiSliceFfiNullableStringMapEntry(runtime);
        out.ptr.set(memory);
        out.len.set(entries.size());
        return out;
    }

    static void writeOptionalString(
            FfiScope scope,
            OptionalValueKernelStringSlice out,
            Optional<String> value) {
        out.tag.set(value.isPresent() ? OPTIONAL_SOME : OPTIONAL_NONE);
        if (value.isPresent()) {
            writeValueString(scope, out.some, value.get());
        }
    }

    static void writeOptionalLong(OptionalValuei64 out, OptionalLong value) {
        out.tag.set(value.isPresent() ? OPTIONAL_SOME : OPTIONAL_NONE);
        if (value.isPresent()) {
            out.some.set(value.getAsLong());
        }
    }

    static void writeOptionalLong(OptionalValuei64 out, Optional<Long> value) {
        out.tag.set(value.isPresent() ? OPTIONAL_SOME : OPTIONAL_NONE);
        if (value.isPresent()) {
            out.some.set(value.get());
        }
    }

    static void writeOptionalUnsignedLong(OptionalValueu64 out, OptionalLong value) {
        out.tag.set(value.isPresent() ? OPTIONAL_SOME : OPTIONAL_NONE);
        if (value.isPresent()) {
            out.some.set(value.getAsLong());
        }
    }

    static void writeLongs(FfiScope scope, KernelI64Slice out, long[] values) {
        if (values.length == 0) {
            writeArray(out, null, 0);
            return;
        }
        Pointer memory =
            scope.alloc(Math.multiplyExact((long) values.length, Long.BYTES)).pointer();
        for (int index = 0; index < values.length; index++) {
            memory.putLong((long) index * Long.BYTES, values[index]);
        }
        writeArray(out, memory, values.length);
    }

    static void writeValueString(
            FfiScope scope, KernelStringSlice out, String value) {
        ScopedPointer string = scope.allocUtf8OrEmpty(value);
        out.ptr.set(string.pointer());
        out.len.set(string.size());
    }

    static void writeArray(FfiStringArray out, Pointer values, long size) {
        out.ptr.set(values);
        out.len.set(size);
    }

    static void writeArray(FfiStringMap out, Pointer values, long size) {
        out.ptr.set(values);
        out.len.set(size);
    }

    static void writeArray(FfiSidecarArray out, Pointer values, long size) {
        out.ptr.set(values);
        out.len.set(size);
    }

    static void writeArray(
            FfiCheckpointNonFileActionArray out, Pointer values, long size) {
        out.ptr.set(values);
        out.len.set(size);
    }

    static void writeArray(FfiSetTransactionArray out, Pointer values, long size) {
        out.ptr.set(values);
        out.len.set(size);
    }

    static void writeArray(FfiDomainMetadataArray out, Pointer values, long size) {
        out.ptr.set(values);
        out.len.set(size);
    }

    static void writeArray(KernelI64Slice out, Pointer values, long size) {
        out.ptr.set(values);
        out.len.set(size);
    }

    static <T extends Struct, V> Pointer packArray(
            FfiScope scope, List<V> values, Supplier<T> factory, BiConsumer<T, V> write) {
        if (values.isEmpty()) {
            return null;
        }
        int stride = Struct.size(factory.get());
        Pointer memory = allocateArray(scope, values.size(), stride);
        for (int index = 0; index < values.size(); index++) {
            write.accept(view(factory.get(), memory, index, stride), values.get(index));
        }
        return memory;
    }

    static Pointer allocateArray(FfiScope scope, int count, int stride) {
        return scope.alloc(Math.multiplyExact((long) count, stride)).pointer();
    }

    static <T extends Struct> T allocate(FfiScope scope, T value) {
        value.useMemory(scope.alloc(Struct.size(value)).pointer());
        return value;
    }

    static <T extends Struct> T view(T value, Pointer memory, int index, int stride) {
        value.useMemory(memory.slice(Math.multiplyExact((long) index, stride), stride));
        return value;
    }
}
