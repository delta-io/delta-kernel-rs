package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.CallbackError;
import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.EngineCallbackError;

import jnr.ffi.Pointer;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

import delta.io.unified.helpers.arrow.ArrowFFIData;
import delta.io.unified.internal.ffi.bindings.CIterFreeFn;
import delta.io.unified.internal.ffi.bindings.CIterNextFn;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.CloseableIterator;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.schema.Schema.StructType;

/**
 * Utility class for converting a {@link delta.io.unified.engine.PlanExecutor} result into the
 * result struct that kernel expects and writing it to a kernel-owned output pointer.
 *
 * <p>There is one {@code convert*} entry point per FFI result payload variant.
 */
public final class PlanResultConverter {

    private static final Logger LOG = Logger.getLogger(PlanResultConverter.class.getName());

    /**
     * Allocator for Arrow batches handed to the kernel. These batches must outlive a single
     * {@link #convert} call, hence using a single long-lived allocator.
     */
    private static final RootAllocator ROOT_ALLOCATOR = new RootAllocator();

    static final Schema FILE_META_SCHEMA = new Schema(List.of(
        new Field("location", FieldType.notNullable(new ArrowType.Utf8()), null),
        new Field("last_modified", FieldType.notNullable(new ArrowType.Int(64, true)), null),
        new Field("size", FieldType.notNullable(new ArrowType.Int(64, false)), null)));

    private final DeltaKernelLib lib;

    /**
     * Tracks objects that must be kept alive beyond the lifetime of a single
     * {@link #convert} call. The Rust Kernel will invoke a 'free' upcall to remove these objects
     */
    private final Set<Object> liveObjects;

    public PlanResultConverter() {
        this.lib = FfiRuntime.lib();
        this.liveObjects = Collections.newSetFromMap(new ConcurrentHashMap<>());
    }

    /**
     * Convert a "unit" result (no payload) into a kernel-owned result struct.
     */
    public void convertUnit(Pointer out) {
        Objects.requireNonNull(out, "out");
        lib.kernel_EngineExecResultCPlanResult_set_success_unit(out);
    }

    /**
     * Convert a stream of engine-data batches into a kernel-owned result struct. Each
     * {@link VectorSchemaRoot} is exported and wrapped into a kernel engine-data handle internally.
     * This method closes {@code batches} if callback publication fails; after publication, the
     * kernel's free callback owns closing it.
     */
    public void convertData(CloseableIterator<VectorSchemaRoot> batches, Pointer out) {
        Objects.requireNonNull(batches, "batches");
        Objects.requireNonNull(out, "out");
        IterAdapter<VectorSchemaRoot> adapter = null;
        try {
            adapter = new IterAdapter<VectorSchemaRoot>(
                batches,
                lib::kernel_OptionalValueEngineExecResultHandle_set_none,
                this::nextEngineData,
                lib::kernel_OptionalValueEngineExecResultHandle_set_failure);
            liveObjects.add(adapter);
            lib.kernel_EngineExecResultCPlanResult_set_success_data(
                out, null, adapter.nextStub, adapter.freeStub);
        } catch (RuntimeException | Error failure) {
            if (adapter != null) {
                liveObjects.remove(adapter);
            }
            ResourceCleanup.closeSuppressing(batches, failure);
            throw failure;
        }
    }

    /**
     * Convert a stream of raw byte buffers into a kernel-owned result struct.
     * This method closes {@code buffers} if callback publication fails; after publication, the
     * kernel's free callback owns closing it.
     */
    public void convertBytes(CloseableIterator<byte[]> buffers, Pointer out) {
        Objects.requireNonNull(buffers, "buffers");
        Objects.requireNonNull(out, "out");
        IterAdapter<byte[]> adapter = null;
        try {
            adapter = new IterAdapter<byte[]>(
                buffers,
                lib::kernel_OptionalValueEngineExecResultArrowArray_set_none,
                this::nextBytes,
                lib::kernel_OptionalValueEngineExecResultArrowArray_set_failure);
            liveObjects.add(adapter);
            lib.kernel_EngineExecResultCPlanResult_set_success_bytes(
                out, null, adapter.nextStub, adapter.freeStub);
        } catch (RuntimeException | Error failure) {
            if (adapter != null) {
                liveObjects.remove(adapter);
            }
            ResourceCleanup.closeSuppressing(buffers, failure);
            throw failure;
        }
    }

    /**
     * Convert a stream of file-metadata entries into a kernel-owned result struct.
     * This method closes {@code files} if callback publication fails; after publication, the
     * kernel's free callback owns closing it.
     */
    public void convertFileMetas(CloseableIterator<FileMeta> files, Pointer out) {
        Objects.requireNonNull(files, "files");
        Objects.requireNonNull(out, "out");
        IterAdapter<FileMeta> adapter = null;
        try {
            adapter = new IterAdapter<FileMeta>(
                files,
                lib::kernel_OptionalValueEngineExecResultArrowArray_set_none,
                this::nextFileMetas,
                lib::kernel_OptionalValueEngineExecResultArrowArray_set_failure);
            liveObjects.add(adapter);
            lib.kernel_EngineExecResultCPlanResult_set_success_file_meta(
                out, null, adapter.nextStub, adapter.freeStub);
        } catch (RuntimeException | Error failure) {
            if (adapter != null) {
                liveObjects.remove(adapter);
            }
            ResourceCleanup.closeSuppressing(files, failure);
            throw failure;
        }
    }

    /**
     * Convert a Parquet footer schema into a kernel-owned result struct.
     */
    public void convertParquetFooter(StructType schema, Pointer out) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(out, "out");
        // Serialize the proto schema and hand it to the kernel as an owned bytes handle.
        byte[] schemaBytes = schema.toByteArray();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer buf = scope.allocBytes(schemaBytes);
            Pointer schemaProto = lib.kernel_allocate_kernel_bytes(buf.pointer(), buf.size());
            lib.kernel_EngineExecResultCPlanResult_set_success_parquet_footer(out, schemaProto);
        }
    }

    // === Arrow payload builders =================================================
    //
    // Helpers for building and exporting Arrow batches to pass to kernel.
    // Package visible for testing.

    static ArrowArray bytesToArrow(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        try (VarBinaryVector vec = new VarBinaryVector("data", ROOT_ALLOCATOR)) {
            vec.allocateNew(1);
            vec.setSafe(0, payload);
            vec.setValueCount(1);
            // The export transfers buffer ownership to the ArrowArray struct, so closing `vec`
            // afterward is safe. The ArrowArray itself will be freed by kernel.
            ArrowArray array = ArrowArray.allocateNew(ROOT_ALLOCATOR);
            try {
                Data.exportVector(ROOT_ALLOCATOR, vec, null, array);
                return array;
            } catch (Throwable t) {
                array.close();
                throw t;
            }
        }
    }

    static ArrowArray fileMetasToArrow(List<FileMeta> rows) {
        Objects.requireNonNull(rows, "rows");
        int count = rows.size();
        if (count == 0) {
            throw new IllegalArgumentException(
                "CFileMetaIterator batch must contain at least one row");
        }
        try (VectorSchemaRoot root = VectorSchemaRoot.create(FILE_META_SCHEMA, ROOT_ALLOCATOR)) {
            VarCharVector locationVec = (VarCharVector) root.getVector("location");
            BigIntVector lastModifiedVec = (BigIntVector) root.getVector("last_modified");
            UInt8Vector sizeVec = (UInt8Vector) root.getVector("size");
            locationVec.allocateNew(count);
            lastModifiedVec.allocateNew(count);
            sizeVec.allocateNew(count);

            for (int i = 0; i < count; i++) {
                FileMeta meta = rows.get(i);
                locationVec.setSafe(i, meta.getLocation().getBytes(StandardCharsets.UTF_8));
                lastModifiedVec.set(i, meta.getLastModified());
                sizeVec.set(i, meta.getSize());
            }
            locationVec.setValueCount(count);
            lastModifiedVec.setValueCount(count);
            sizeVec.setValueCount(count);
            root.setRowCount(count);

            // The export transfers buffer ownership to the ArrowArray struct, so closing `root`
            // afterward is safe. The ArrowArray itself will be freed by kernel.
            ArrowArray array = ArrowArray.allocateNew(ROOT_ALLOCATOR);
            try {
                Data.exportVectorSchemaRoot(ROOT_ALLOCATOR, root, null, array);
                return array;
            } catch (Throwable t) {
                array.close();
                throw t;
            }
        }
    }

    /**
     * Writes the given ArrowArray to the out pointer as a "success" result variant.
     */
    private void yieldArray(Pointer out, ArrowArray array) {
        try {
            Pointer arrayPtr = Pointer.wrap(FfiRuntime.runtime(), array.memoryAddress());
            lib.kernel_OptionalValueEngineExecResultArrowArray_set_some_array(out, arrayPtr);
        } finally {
            try {
                // The _set_some_array call above copies the ArrowArray by value, so we now need
                // to close the Java-side object.
                array.close();
            } catch (Throwable t) {
                // if we fail to close, there's not much else we can do. Just log a warning.
                LOG.log(Level.WARNING,
                    "Failed to close ArrowArray object after yielding to Rust Kernel FFI; "
                        + "the Arrow buffer may have leaked.",
                    t);
            }
        }
    }

    // === Iterator adapter and interfaces =================================================

    /** Functional interface for writing a "None" result to the kernel output pointer. */
    @FunctionalInterface
    private interface NoneEmitter {
        void emit(Pointer out);
    }

    /** Produces one success item by pulling from {@code iterator} and writing to {@code out}. */
    @FunctionalInterface
    private interface SuccessEmitter<T> {
        void emit(CloseableIterator<T> iterator, Pointer out);
    }

    /** Writes a "Failure" result (error code + message handle) to the kernel output pointer. */
    @FunctionalInterface
    private interface FailureEmitter {
        void emit(Pointer out, int errorCode, Pointer msgHandle);
    }

    /**
     * A generic adapter that provides `next` + `free` upcall stubs to the kernel.
     * The stubs are per-instance and capture all state needed to implement the iterator. The
     * adapter takes three function pointers for the different FFI result variants.
     */
    private final class IterAdapter<T> {

        private final CloseableIterator<T> iterator;
        private final NoneEmitter emitNone;
        private final SuccessEmitter<T> emitSuccess;
        private final FailureEmitter emitFailure;
        final CIterNextFn nextStub = this::next;
        final CIterFreeFn freeStub = this::free;

        IterAdapter(
                CloseableIterator<T> iterator,
                NoneEmitter emitNone,
                SuccessEmitter<T> emitSuccess,
                FailureEmitter emitFailure) {
            this.iterator = Objects.requireNonNull(iterator, "iterator");
            this.emitNone = Objects.requireNonNull(emitNone, "emitNone");
            this.emitSuccess = Objects.requireNonNull(emitSuccess, "emitSuccess");
            this.emitFailure = Objects.requireNonNull(emitFailure, "emitFailure");
        }

        private void next(Pointer state, Pointer out) {
            CallbackError.clear();
            try {
                if (!iterator.hasNext()) {
                    emitNone.emit(out);
                    return;
                }
                emitSuccess.emit(iterator, out);
            } catch (Throwable t) {
                EngineCallbackError err =
                    EngineCallbackError.fromCallbackThrowable(t);
                Pointer msgHandle = err.allocateMessage();
                if (msgHandle != null) {
                    emitFailure.emit(out, err.errorCode(), msgHandle);
                }
                // Otherwise leave `out` as Some(Uninit); kernel reports an internal error.
            }
        }

        private void free(Pointer state) {
            try {
                iterator.close();
            } finally {
                liveObjects.remove(this);
            }
        }
    }

    // === Success producers ==================================================
    //
    // Each pulls the next valid item from the iterator and writes it to the kernel output
    // pointer. Used as `SuccessEmitter` closures for the corresponding FFI result variant.

    private void nextEngineData(CloseableIterator<VectorSchemaRoot> iterator, Pointer out) {
        VectorSchemaRoot root = iterator.next();
        try {
            // Export the batch and hand it to the kernel as an engine-data handle. exportFfiBatch
            // retains references to the batch buffers, so closing `root` afterward is safe once
            // the kernel has taken ownership in getEngineData.
            //
            // The batch is built by the caller's PlanExecutor, so its buffers belong to that
            // executor's allocator. Arrow's C Data export requires the export allocator to share
            // a memory root with those buffers, so derive the allocator from the batch itself.
            ArrowFFIData ffiData = ArrowFFIData.exportFfiBatch(allocatorOf(root), root);
            try (EngineDataImpl engineData = EngineDataImpl.getEngineData(null, ffiData)) {
                engineData.consumeHandle(handle ->
                    lib.kernel_OptionalValueEngineExecResultHandle_set_some_engine_data(out, handle));
            }
        } finally {
            root.close();
        }
    }

    /**
     * Determine the allocator that was used to allocate the given root. Falls back to
     * {@link #ROOT_ALLOCATOR} for the degenerate schema-less batch (no field vectors,
     * hence no buffers to associate).
     */
    private static BufferAllocator allocatorOf(VectorSchemaRoot root) {
        List<FieldVector> vectors = root.getFieldVectors();
        return vectors.isEmpty() ? ROOT_ALLOCATOR : vectors.get(0).getAllocator();
    }

    private void nextBytes(CloseableIterator<byte[]> iterator, Pointer out) {
        yieldArray(out, bytesToArrow(iterator.next()));
    }

    private void nextFileMetas(CloseableIterator<FileMeta> iterator, Pointer out) {
        List<FileMeta> batch = new ArrayList<>();
        while (iterator.hasNext()) {
            batch.add(iterator.next());
        }
        yieldArray(out, fileMetasToArrow(batch));
    }
}
