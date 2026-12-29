package delta.io.unified.helpers.arrow;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.BaseStruct;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;

/**
 * Engine-agnostic carrier for an Arrow batch exported through the Arrow C Data
 * Interface: a paired {@link ArrowArray} (data) and {@link ArrowSchema}
 * (descriptor). The two structs are produced by {@link #exportFfiBatch} (used by
 * {@link ActionRowConverter#buildArrowBatch} / {@link RemoveActionConverter#buildArrowBatch}
 * and the test conversion utilities); each backend wraps them in its own engine-data handle
 * (the kernel's {@code get_engine_data} expects pointers to these structs).
 *
 * <p>{@link #close()} releases each export that is still live, then frees both structs. A
 * consumer that takes an export must move it, as the C Data Interface defines: copy the struct
 * and set the source's release callback to NULL, which makes the release in {@link #close()} a
 * no-op. The {@code kernel_get_engine_data} shim moves the array this way and only borrows the
 * schema, so closing this object after the call releases the schema and nothing else.
 */
public class ArrowFFIData implements AutoCloseable {
    private final ArrowArray array;
    private final ArrowSchema schema;

    public ArrowFFIData(ArrowArray array, ArrowSchema schema) {
        this.array = array;
        this.schema = schema;
    }

    @Override
    public void close() {
        try {
            releaseAndClose(array);
        } finally {
            releaseAndClose(schema);
        }
    }

    public ArrowArray getArray() {
        return array;
    }

    public ArrowSchema getSchema() {
        return schema;
    }

    /**
     * Export a built {@link VectorSchemaRoot} through the Arrow C Data Interface and wrap the
     * resulting pair into an {@link ArrowFFIData}.
     *
     * <p>The two FFI structs are allocated from {@code allocator}, which must outlive the FFI
     * handoff: the kernel invokes the array's release callback when it drops the data, so
     * callers pass a process-lifetime root allocator (not the transient child allocator that hosts
     * {@code root}). If any export step throws, the partial exports are released and closed before
     * rethrowing so they do not strand on {@code allocator}. On success the locals are nulled so the
     * {@code finally} block is a no-op and ownership transfers cleanly to the returned
     * {@link ArrowFFIData}.
     */
    public static ArrowFFIData exportFfiBatch(BufferAllocator allocator, VectorSchemaRoot root) {
        ArrowSchema ffiSchema = ArrowSchema.allocateNew(allocator);
        ArrowArray ffiArray = null;
        try {
            Data.exportSchema(allocator, root.getSchema(), null, ffiSchema);
            ffiArray = ArrowArray.allocateNew(allocator);
            Data.exportVectorSchemaRoot(allocator, root, null, ffiArray);
            ArrowFFIData data = new ArrowFFIData(ffiArray, ffiSchema);
            ffiSchema = null; // ownership transferred
            ffiArray = null;
            return data;
        } finally {
            try {
                releaseAndClose(ffiSchema);
            } finally {
                releaseAndClose(ffiArray);
            }
        }
    }

    /** Release a live export, then free its struct; release() is a no-op once released or moved. */
    private static void releaseAndClose(BaseStruct struct) {
        if (struct == null) {
            return;
        }
        try {
            struct.release();
        } finally {
            struct.close();
        }
    }
}
