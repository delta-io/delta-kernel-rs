package delta.io.unified.internal.ffi;

import delta.io.unified.snapshot.Metadata;

import jnr.ffi.Runtime;
import jnr.ffi.Pointer;

import delta.io.unified.internal.ffi.bindings.FfiMetadata;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.MetadataVisitor;

/** Converts metadata actions between Java values and generated ABI structs. */
public final class MetadataConverter {
    private MetadataConverter() {}

    /** Copies only the metadata action while borrowing the supplied snapshot. */
    static Metadata fromSnapshot(Pointer snapshot) {
        Metadata[] result = new Metadata[1];
        try (UpcallGuard guard = new UpcallGuard()) {
            MetadataVisitor visitor = (context, value) -> guard.run(() ->
                result[0] = fromFfi(FfiConverterUtils.readStruct(
                    new FfiMetadata(FfiRuntime.runtime()), value)));
            guard.invoke("snapshot_visit_metadata",
                () -> FfiRuntime.lib().snapshot_visit_metadata(snapshot, null, visitor), visitor);
            if (result[0] == null) {
                throw new IllegalStateException("metadata visitor did not return an action");
            }
            return result[0];
        }
    }

    /** Copies a borrowed metadata action without parsing its schema JSON. */
    public static Metadata fromFfi(FfiMetadata value) {
        String schema = FfiConverterUtils.readString(value.schema_string);
        return new Metadata(
            FfiConverterUtils.readString(value.id),
            FfiConverterUtils.readOptionalString(value.name),
            FfiConverterUtils.readOptionalString(value.description),
            FfiConverterUtils.readString(value.format_provider),
            FfiConverterUtils.readMap(value.format_options), schema,
            FfiConverterUtils.readStrings(value.partition_columns),
            FfiConverterUtils.readOptionalLong(value.created_time).stream().boxed().findFirst(),
            FfiConverterUtils.readMap(value.configuration));
    }

    /** Packs the metadata action into storage owned by the supplied scope. */
    public static void write(
            FfiScope scope, Runtime runtime, FfiMetadata out, Metadata metadata) {
        FfiConverterUtils.writeValueString(scope, out.id, metadata.id());
        FfiConverterUtils.writeOptionalString(scope, out.name, metadata.name());
        FfiConverterUtils.writeOptionalString(
            scope, out.description, metadata.description());
        FfiConverterUtils.writeValueString(
            scope, out.format_provider, metadata.formatProvider());
        FfiConverterUtils.writeMap(
            scope, runtime, out.format_options, metadata.formatOptions());
        FfiConverterUtils.writeValueString(
            scope, out.schema_string, metadata.schemaString());
        FfiConverterUtils.writeStrings(
            scope,
            runtime,
            out.partition_columns,
            metadata.partitionColumns());
        FfiConverterUtils.writeOptionalLong(out.created_time, metadata.createdTime());
        FfiConverterUtils.writeMap(
            scope, runtime, out.configuration, metadata.configuration());
    }
}
