package delta.io.unified.engine;

import java.util.List;

import org.apache.arrow.vector.VectorSchemaRoot;

import delta.io.unified.CloseableIterator;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.schema.Schema;

/**
 * Executes I/O operations and query plans produced by kernel-rs.
 * I/O and query methods default to {@link UnsupportedOperationException}, so implementations
 * support only the operations they handle.
 */
public interface PlanExecutor {

    /**
     * Returns the executor's declared execution capabilities.
     *
     * <p>Return {@link PlanExecutorCapabilities#IoOnly} for an executor limited to I/O and file
     * scans. Kernel then performs protocol and metadata replay through engine handlers. Handler
     * I/O and explicitly requested plans still use this executor in either mode. This value is
     * captured when the engine is created and must remain constant for its lifetime.
     *
     * @return non-null capabilities other than {@link PlanExecutorCapabilities#UNRECOGNIZED}
     */
    default PlanExecutorCapabilities capabilities() {
        return PlanExecutorCapabilities.Full;
    }

    /**
     * List files at or after the given location.
     *
     * @param url the location to list from
     * @return a stream of file-metadata entries
     * @throws Exception to signal an execution failure
     */
    default CloseableIterator<FileMeta> listFiles(String url) throws Exception {
        throw new UnsupportedOperationException("listFiles is not supported");
    }

    /**
     * Read the requested byte slices.
     *
     * @param files the file slices to read, each an optional half-open byte range of a file
     * @return a stream of raw byte buffers, one per requested slice
     * @throws Exception to signal an execution failure
     */
    default CloseableIterator<byte[]> readBytes(List<FileSlice> files) throws Exception {
        throw new UnsupportedOperationException("readBytes is not supported");
    }

    /**
     * Stat a single file.
     *
     * @param url the location of the file to stat
     * @return the file-metadata entry for the requested file
     * @throws Exception to signal an execution failure
     */
    default FileMeta headFile(String url) throws Exception {
        throw new UnsupportedOperationException("headFile is not supported");
    }

    /**
     * Write bytes to a destination.
     *
     * @param url the destination location to write to
     * @param data the bytes to write
     * @param overwrite whether to overwrite an existing file at the destination
     * @throws Exception to signal an execution failure
     */
    default void writeBytes(String url, byte[] data, boolean overwrite) throws Exception {
        throw new UnsupportedOperationException("writeBytes is not supported");
    }

    /**
     * Atomically copy a file from a source to a destination.
     *
     * @param source the source location to copy from
     * @param destination the destination location to copy to
     * @throws Exception to signal an execution failure
     */
    default void atomicCopy(String source, String destination) throws Exception {
        throw new UnsupportedOperationException("atomicCopy is not supported");
    }

    /**
     * Read a Parquet file footer and return its schema.
     *
     * @param file the file-metadata entry describing the Parquet file to read
     * @return the Parquet file's schema as a kernel proto {@code StructType}
     * @throws Exception to signal an execution failure
     */
    default Schema.StructType parquetFooter(FileMeta file) throws Exception {
        throw new UnsupportedOperationException("parquetFooter is not supported");
    }

    /**
     * Execute a logical query plan.
     *
     * @param plan the deserialized proto {@code Plan}
     * @return a stream of columnar engine-data batches, each an Arrow {@link VectorSchemaRoot}
     * @throws Exception to signal an execution failure
     */
    default CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) throws Exception {
        throw new UnsupportedOperationException("executeQuery is not supported");
    }
}
