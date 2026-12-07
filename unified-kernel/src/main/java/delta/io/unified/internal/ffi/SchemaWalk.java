package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.SchemaConstructorAdapter;

import delta.io.unified.internal.ffi.FfiStrings;
import delta.io.unified.internal.ffi.UpcallGuard;

import delta.io.unified.schema.StructType;

import jnr.ffi.Pointer;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.SchemaAllocFn;
import delta.io.unified.internal.ffi.bindings.SchemaVisitFn;
import delta.io.unified.internal.schema.StructTypeConstructor;
import delta.io.unified.internal.schema.SchemaConstructor;

/**
 * Builds a Java schema from a kernel schema handle by driving the kernel's
 * {@code visit_schema} callbacks.
 *
 * <p>The handle stays the caller's to free: these methods borrow it.
 */
public final class SchemaWalk {

    private SchemaWalk() {}

    /** Decodes a JSON field-metadata value using the schema visitor's representation. */
    public static Object metadataValue(String key, String json) {
        return SchemaConstructorAdapter.typeMetadataValue(key,
            delta.io.unified.internal.ffi.bindings.MetadataMapVisitor.VALUE_KIND_JSON, json);
    }

    /** Walk a schema handle into the kernel's own {@link StructType}. */
    public static StructType walkSchema(Pointer schemaHandle, DeltaKernelLib lib) {
        return walkSchema(schemaHandle, lib, StructTypeConstructor.INSTANCE);
    }

    /**
     * Typed counterpart of {@link #walkSchema(Pointer, DeltaKernelLib)}: drives the
     * visit callbacks through a caller-supplied {@link SchemaConstructor}.
     *
     * <p>Each visited field also drives a {@code visit_metadata_map} call, which carries
     * the field's {@code FieldMetadata} (column-mapping IDs, physical names) through to the
     * constructor. Skip it and consumers of column-mapping metadata see empty metadata, then
     * fail at read time. Each value is typed from the kernel's {@code CMetadataValueKind} tag
     * inside {@link SchemaConstructorAdapter}, so kernel-typed callers get the spec'd types
     * (e.g. a {@link Long} column-mapping id).
     */
    public static <S, F> S walkSchema(
            Pointer schemaHandle, DeltaKernelLib lib, SchemaConstructor<S, F> sc) {
        SchemaConstructorAdapter<S, F> adapter = new SchemaConstructorAdapter<>(sc);
        UpcallGuard guard = new UpcallGuard();
        SchemaAllocFn alloc = reserve -> guard.runWith(
            () -> adapter.allocateList(reserve), -1L);
        SchemaVisitFn visit = (
            kind, sibling,
            namePtr, nameLen,
            isNullable,
            metaPtr,
            childListId,
            precision, scale,
            crsPtr, crsLen,
            algorithmPtr, algorithmLen
        ) -> guard.run(() -> adapter.addField(
            lib, guard,
            kind, sibling, FfiStrings.readUtf8(namePtr, nameLen), isNullable != 0,
            metaPtr, childListId, precision, scale,
            FfiStrings.readUtf8(crsPtr, crsLen),
            FfiStrings.readUtf8(algorithmPtr, algorithmLen)));
        long topListId = guard.invoke("visit_schema",
            () -> lib.kernel_visit_schema(schemaHandle, alloc, visit),
            alloc, visit);
        return adapter.buildResult(topListId);
    }
}
