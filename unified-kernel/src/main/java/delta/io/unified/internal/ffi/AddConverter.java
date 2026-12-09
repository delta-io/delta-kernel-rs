package delta.io.unified.internal.ffi;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;
import delta.io.unified.DeletionVectorDescriptor;
import delta.io.unified.snapshot.Add;
import delta.io.unified.internal.ffi.bindings.FfiAdd;
import delta.io.unified.internal.ffi.bindings.FfiDeletionVectorDescriptor;
import delta.io.unified.internal.ffi.bindings.FfiNullableStringMapEntry;
import delta.io.unified.internal.ffi.bindings.FfiScope;

/** Copies and packs Add actions retained by exported CRC state. */
final class AddConverter {
    private AddConverter() {}

    static Add fromFfi(FfiAdd value) {
        Runtime runtime = value.getRuntime();
        Map<String, String> partitions = FfiConverterUtils.readMap(
            runtime, value.partition_values.ptr.get(), value.partition_values.len.get());
        Optional<Map<String, Optional<String>>> tags = Optional.empty();
        if (FfiConverterUtils.isSome(value.tags.tag.get())) {
            Map<String, Optional<String>> values = new LinkedHashMap<>();
            FfiConverterUtils.readArray(value.tags.some.ptr.get(), value.tags.some.len.get(),
                () -> new FfiNullableStringMapEntry(runtime), row -> values.put(
                    FfiConverterUtils.readString(row.key),
                    FfiConverterUtils.readOptionalString(row.value)));
            tags = Optional.of(values);
        }
        return new Add(FfiConverterUtils.readString(value.path), partitions,
            value.size.get(), value.modification_time.get(), value.data_change.get() != 0,
            FfiConverterUtils.readOptionalString(value.stats), tags,
            Optional.ofNullable(value.deletion_vector.get()).map(pointer -> fromFfi(
                FfiConverterUtils.readStruct(new FfiDeletionVectorDescriptor(runtime), pointer))),
            FfiConverterUtils.readOptionalLong(value.base_row_id),
            FfiConverterUtils.readOptionalLong(value.default_row_commit_version),
            FfiConverterUtils.readOptionalString(value.clustering_provider));
    }

    private static DeletionVectorDescriptor fromFfi(FfiDeletionVectorDescriptor value) {
        var storage = switch (value.storage_type.get()) {
            case DvFfiCodes.STORAGE_TYPE_PERSISTED_RELATIVE ->
                DeletionVectorDescriptor.StorageType.PERSISTED_RELATIVE;
            case DvFfiCodes.STORAGE_TYPE_INLINE ->
                DeletionVectorDescriptor.StorageType.INLINE;
            case DvFfiCodes.STORAGE_TYPE_PERSISTED_ABSOLUTE ->
                DeletionVectorDescriptor.StorageType.PERSISTED_ABSOLUTE;
            default -> throw new IllegalArgumentException("invalid deletion-vector storage type");
        };
        return new DeletionVectorDescriptor(storage,
            FfiConverterUtils.readString(value.path_or_inline_dv),
            FfiConverterUtils.isSome(value.offset.tag.get())
                ? Optional.of(value.offset.some.get()) : Optional.empty(),
            value.size_in_bytes.get(), value.cardinality.get());
    }

    static Pointer pack(FfiScope scope, Runtime runtime, List<Add> files) {
        return FfiConverterUtils.packArray(scope, files, () -> new FfiAdd(runtime),
            (out, value) -> write(scope, runtime, out, value));
    }

    private static void write(FfiScope scope, Runtime runtime, FfiAdd out, Add value) {
        FfiConverterUtils.writeValueString(scope, out.path, value.path());
        out.size.set(value.size());
        out.modification_time.set(value.modificationTime());
        out.data_change.set(value.dataChange() ? 1 : 0);
        FfiConverterUtils.writeOptionalString(scope, out.stats, value.stats());
        FfiConverterUtils.writeOptionalLong(out.base_row_id, value.baseRowId());
        FfiConverterUtils.writeOptionalLong(
            out.default_row_commit_version, value.defaultRowCommitVersion());
        FfiConverterUtils.writeOptionalString(
            scope, out.clustering_provider, value.clusteringProvider());
        Map<String, String> partitions = value.partitionValues();
        out.partition_values.ptr.set(FfiConverterUtils.writeMap(scope, runtime, partitions));
        out.partition_values.len.set(partitions.size());
        out.tags.tag.set(value.tags().isPresent()
            ? FfiConverterUtils.OPTIONAL_SOME : FfiConverterUtils.OPTIONAL_NONE);
        value.tags().ifPresent(tags -> {
            int tagStride = Struct.size(new FfiNullableStringMapEntry(runtime));
            Pointer tagsMemory = tags.isEmpty() ? null
                : FfiConverterUtils.allocateArray(scope, tags.size(), tagStride);
            int tagIndex = 0;
            for (var entry : tags.entrySet()) {
                var row = FfiConverterUtils.view(
                    new FfiNullableStringMapEntry(runtime), tagsMemory, tagIndex++, tagStride);
                FfiConverterUtils.writeValueString(scope, row.key, entry.getKey());
                FfiConverterUtils.writeOptionalString(scope, row.value, entry.getValue());
            }
            out.tags.some.ptr.set(tagsMemory);
            out.tags.some.len.set(tags.size());
        });
        out.deletion_vector.set(value.deletionVector().map(dv -> {
            FfiDeletionVectorDescriptor row = FfiConverterUtils.allocate(
                scope, new FfiDeletionVectorDescriptor(runtime));
            row.storage_type.set(dv.storageType().ffiCode());
            FfiConverterUtils.writeValueString(
                scope, row.path_or_inline_dv, dv.pathOrInlineDv());
            row.offset.tag.set(dv.offset().isPresent()
                ? FfiConverterUtils.OPTIONAL_SOME : FfiConverterUtils.OPTIONAL_NONE);
            dv.offset().ifPresent(row.offset.some::set);
            row.size_in_bytes.set(dv.sizeInBytes());
            row.cardinality.set(dv.cardinality());
            return Struct.getMemory(row);
        }).orElse(null));
    }
}
