package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/**
 * Flat-dispatch FFI callback for every {@code visit_<type>} slot of the
 * kernel's {@code EngineSchemaVisitor}. The C trampoline (see
 * {@code kernel_helpers.c::kernel_visit_*_tramp}) packs each type-specific kernel
 * callback into this single signature, distinguishing types by an integer
 * {@code kind} code.
 *
 * <p>The canonical {@code kind} code definitions live on
 * {@link delta.io.unified.internal.ffi.SchemaListBuilder} ({@code KIND_STRUCT} = 0,
 * {@code KIND_ARRAY} = 1, ...). The C trampoline mirrors them as
 * {@code NATIVE_SCHEMA_KIND_*} macros in {@code kernel_helpers.c} (load-bearing for
 * its dispatch switches); both must stay in sync with the Java values.
 *
 * <p>{@code childListId} is meaningful for {@code struct/array/map}
 * ({@code KIND_STRUCT}/{@code KIND_ARRAY}/{@code KIND_MAP}) and 0 otherwise.
 * {@code precision/scale} are meaningful only for {@code KIND_DECIMAL}; the
 * trampoline writes 0 for non-decimal types.
 * {@code crs} is meaningful for {@code KIND_GEOMETRY}/{@code KIND_GEOGRAPHY};
 * {@code algorithm} is meaningful only for {@code KIND_GEOGRAPHY}.
 *
 * <p>{@code metaPtr} is the kernel's per-field {@code CMetadataMap*} (the field's
 * Delta {@code FieldMetadata}, with each value's type preserved). Pass it to
 * {@link DeltaKernelLib#visit_metadata_map} to enumerate the entries; useful for
 * surfacing column-mapping IDs / physical names to consumers. The pointer is
 * valid only for the duration of the visit callback.
 */
@FunctionalInterface
public interface SchemaVisitFn {

    @Delegate
    void call(
        int kind,
        long siblingListId,
        Pointer namePtr, long nameLen,
        byte isNullable,
        Pointer metaPtr,
        long childListId,
        int precision, int scale,
        Pointer crsPtr, long crsLen,
        Pointer algorithmPtr, long algorithmLen
    );
}
