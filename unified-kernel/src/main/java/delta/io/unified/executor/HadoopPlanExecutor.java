package delta.io.unified.executor;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.Function;

import delta.io.unified.CloseableIterator;
import delta.io.unified.engine.PlanExecutor;
import delta.io.unified.engine.PlanExecutorCapabilities;
import delta.io.unified.internal.util.FileListing;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.schema.Schema;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Executes Hadoop storage reads and single JSON or Parquet scan plans.
 *
 * <p>The filesystem and allocator are borrowed from the caller and are never closed. The scan
 * reader must return batches with the requested physical schema, allocated by the supplied
 * allocator. The executor owns each returned batch iterator and closes it when exhausted, closed,
 * or failed; batches returned by {@link CloseableIterator#next()} are owned by the caller.
 */
public final class HadoopPlanExecutor implements PlanExecutor {
    private static final String METADATA_SPEC_KEY = "delta.metadataSpec";
    private static final String FILE_PATH_SPEC = "_file";
    private static final int GENERATED_FILE_PATH_COLUMN = -1;

    /** A batch and the scan file it came from. The caller owns the batch. */
    public record ScanFileBatch(ScanFile file, VectorSchemaRoot batch) {
        public ScanFileBatch {
            Objects.requireNonNull(file, "file");
            Objects.requireNonNull(batch, "batch");
        }
    }

    /** Reads scan files and returns Arrow batches for their physical schema. */
    public interface ScanFileReader {
        /** Reads one JSON file using the supplied physical schema. */
        CloseableIterator<VectorSchemaRoot> readJson(
                ScanFile file, Schema.StructType physicalSchema, BufferAllocator allocator);

        /** Reads one Parquet file using the supplied physical schema. */
        CloseableIterator<VectorSchemaRoot> readParquet(
                ScanFile file, Schema.StructType physicalSchema, BufferAllocator allocator);

        /**
         * Reads files lazily. A reader may read ahead, but must emit all batches for each file
         * in row order before emitting any for the next file, as required by Kernel's Parquet
         * handler. Each batch must be tagged with a scan file equal to its originating input.
         * Closing the iterator releases unread resources; the caller owns each returned batch.
         */
        default CloseableIterator<ScanFileBatch> readParquetFiles(
                List<ScanFile> files, Schema.StructType physicalSchema, BufferAllocator allocator) {
            return readFilesSerially(files, file -> readParquet(file, physicalSchema, allocator));
        }
    }

    private static CloseableIterator<ScanFileBatch> readFilesSerially(
            List<ScanFile> files,
            Function<ScanFile, CloseableIterator<VectorSchemaRoot>> readFile) {
        var remaining = files.iterator();
        return new CloseableIterator<>() {
            private CloseableIterator<VectorSchemaRoot> current;
            private ScanFile file;
            private boolean closed;

            @Override
            public boolean hasNext() {
                if (closed) return false;
                try {
                    while (current == null || !current.hasNext()) {
                        if (current != null) {
                            var finished = current;
                            current = null;
                            finished.close();
                        }
                        if (!remaining.hasNext()) {
                            close();
                            return false;
                        }
                        file = remaining.next();
                        current = Objects.requireNonNull(
                            readFile.apply(file), "scan reader returned null");
                    }
                    return true;
                } catch (RuntimeException | Error failure) {
                    closeSuppressing(failure);
                    throw failure;
                }
            }

            @Override
            public ScanFileBatch next() {
                if (!hasNext()) throw new NoSuchElementException();
                try {
                    return new ScanFileBatch(file, current.next());
                } catch (RuntimeException | Error failure) {
                    closeSuppressing(failure);
                    throw failure;
                }
            }

            @Override
            public void close() {
                if (!closed) {
                    closed = true;
                    if (current != null) current.close();
                }
            }

            private void closeSuppressing(Throwable failure) {
                try {
                    close();
                } catch (RuntimeException | Error closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
        };
    }

    private final BufferAllocator allocator;
    private final FileSystem fileSystem;
    private final ScanFileReader scanFileReader;

    /** Borrow a filesystem, allocator, and scan reader supplied by the caller. */
    public HadoopPlanExecutor(
            FileSystem fileSystem,
            BufferAllocator allocator,
            ScanFileReader scanFileReader) {
        this.allocator = Objects.requireNonNull(allocator, "allocator");
        this.fileSystem = Objects.requireNonNull(fileSystem, "fileSystem");
        this.scanFileReader = Objects.requireNonNull(scanFileReader, "scanFileReader");
    }

    @Override
    public FileMeta headFile(String url) throws IOException {
        var status = fileSystem.getFileStatus(path(url));
        if (!status.isFile()) {
            throw new FileNotFoundException("Not a file: " + url);
        }
        return fileMeta(status);
    }

    @Override
    public CloseableIterator<FileMeta> listFiles(String url) throws IOException {
        Path marker = fileSystem.makeQualified(path(url));
        var files = FileListing.atOrAfter(
                Arrays.stream(fileSystem.listStatus(marker.getParent())),
                status -> status.getPath().getName(), marker.getName())
            .map(this::fileMeta)
            .toList();
        return CloseableIterator.fromList(files);
    }

    @Override
    public CloseableIterator<byte[]> readBytes(List<FileSlice> files) {
        var slices = List.copyOf(files).iterator();
        return new CloseableIterator<>() {
            private boolean closed;

            @Override
            public boolean hasNext() {
                return !closed && slices.hasNext();
            }

            @Override
            public byte[] next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                try {
                    return readSlice(slices.next());
                } catch (IOException failure) {
                    close();
                    throw new UncheckedIOException(failure);
                } catch (RuntimeException | Error failure) {
                    close();
                    throw failure;
                }
            }

            @Override
            public void close() {
                closed = true;
            }
        };
    }

    private byte[] readSlice(FileSlice slice) throws IOException {
        Path source = path(slice.getUrl());
        long length = headFile(slice.getUrl()).getSize();
        long start = slice.hasRangeStart() ? slice.getRangeStart() : 0;
        long end = slice.hasRangeEnd() ? slice.getRangeEnd() : length;
        if (start < 0 || end < start || end > length) {
            throw new IllegalArgumentException("Invalid byte range: [" + start + ", " + end + ")");
        }
        if (end - start > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Byte range size " + (end - start)
                + " exceeds maximum single read size of " + Integer.MAX_VALUE + " bytes");
        }
        byte[] bytes = new byte[(int) (end - start)];
        try (var input = fileSystem.open(source)) {
            input.readFully(start, bytes);
        }
        return bytes;
    }

    @Override
    public Schema.StructType parquetFooter(FileMeta file) throws IOException {
        if (file.getSize() < 0) {
            throw new IllegalArgumentException("Negative Parquet file size");
        }
        // TODO: Add a plan-executor footer callback for engines that need custom footer reads.
        return HadoopParquetFooter.read(fileSystem, path(file.getLocation()), file.getSize());
    }

    private static Path path(String url) {
        URI uri = URI.create(url);
        if (!uri.isAbsolute() || uri.isOpaque() || uri.getPath() == null
                || !uri.getPath().startsWith("/") || uri.getRawQuery() != null
                || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("Expected an absolute filesystem URL: " + url);
        }
        return new Path(uri);
    }

    private FileMeta fileMeta(org.apache.hadoop.fs.FileStatus status) {
        return FileMeta.newBuilder()
            .setLocation(toKernelUrl(fileSystem.makeQualified(status.getPath())))
            .setSize(status.getLen())
            .setLastModified(status.getModificationTime())
            .build();
    }

    private static String toKernelUrl(Path path) {
        String url = path.toUri().toASCIIString();
        return url.startsWith("file:///")
            ? "file:/" + url.substring("file:///".length())
            : url;
    }

    @Override
    public PlanExecutorCapabilities capabilities() {
        return PlanExecutorCapabilities.IoOnly;
    }

    @Override
    public CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) {
        if (plan.getNodesCount() != 1 || plan.getNodes(0).getInputsCount() != 0) {
            throw new UnsupportedOperationException(
                "Only a single JSON or Parquet leaf scan is supported");
        }

        var operation = plan.getNodes(0).getOp();
        // Kernel represents a scan over an empty file set as zero-row Values.
        if (operation.hasValues() && operation.getValues().getRowsCount() == 0) {
            return CloseableIterator.fromList(List.of());
        }
        if (operation.hasScanJson()) {
            var scan = operation.getScanJson();
            rejectConstants(scan.getFileConstantColumnsCount(), scan.getFilesList());
            return new ArrowBatches(scan.getFilesList(), scan.getSchema(), false);
        }
        if (operation.hasScanParquet()) {
            var scan = operation.getScanParquet();
            rejectConstants(scan.getFileConstantColumnsCount(), scan.getFilesList());
            return new ArrowBatches(scan.getFilesList(), scan.getSchema(), true);
        }
        throw new UnsupportedOperationException(
            "Unsupported query plan operator: " + operation.getOpCase());
    }

    private static void rejectConstants(int constantColumnCount, List<ScanFile> files) {
        boolean hasValues = files.stream().anyMatch(file -> file.getFileConstantsCount() != 0);
        if (constantColumnCount != 0 || hasValues) {
            throw new UnsupportedOperationException("File constant columns are not supported");
        }
    }

    private static void rejectNestedMetadata(Schema.DataType type) {
        switch (type.getKindCase()) {
            case STRUCT -> {
                for (var field : type.getStruct().getFieldsList()) {
                    if (field.containsMetadata(METADATA_SPEC_KEY)) {
                        throw new UnsupportedOperationException(
                            "Unsupported metadata column: " + field.getName());
                    }
                    rejectNestedMetadata(field.getDataType());
                }
            }
            case ARRAY -> rejectNestedMetadata(type.getArray().getElementType());
            case MAP -> {
                rejectNestedMetadata(type.getMap().getKeyType());
                rejectNestedMetadata(type.getMap().getValueType());
            }
            default -> { }
        }
    }

    private final class ArrowBatches implements CloseableIterator<VectorSchemaRoot> {
        private final List<ScanFile> scanFiles;
        private final Schema.StructType schema;
        // For each column in the requested scan schema, stores its zero-based reader column index,
        // or GENERATED_FILE_PATH_COLUMN to generate its value from the current file URL.
        private final int[] sourceColumns;
        private final Schema.StructType physicalSchema;
        private final boolean parquet;
        private CloseableIterator<ScanFileBatch> input;
        private int fileIndex;
        private String filePath;
        private boolean done;

        private ArrowBatches(List<ScanFile> scanFiles, Schema.StructType schema, boolean parquet) {
            this.scanFiles = List.copyOf(scanFiles);
            this.schema = schema;
            this.parquet = parquet;
            var physical = schema.toBuilder().clearFields();
            this.sourceColumns = new int[schema.getFieldsCount()];
            for (int column = 0; column < schema.getFieldsCount(); column++) {
                var field = schema.getFields(column);
                var spec = field.getMetadataMap().get(METADATA_SPEC_KEY);
                if (spec != null) {
                    if (!spec.hasString() || !spec.getString().equals(FILE_PATH_SPEC)) {
                        throw new UnsupportedOperationException(
                            "Unsupported metadata column: " + spec);
                    }
                    if (field.getDataType().getKindCase() != Schema.DataType.KindCase.PRIMITIVE
                            || !field.getDataType().getPrimitive().hasSimple()
                            || field.getDataType().getPrimitive().getSimple()
                                != Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING) {
                        throw new UnsupportedOperationException(
                            "File path metadata column must have string type");
                    }
                    sourceColumns[column] = GENERATED_FILE_PATH_COLUMN;
                } else {
                    rejectNestedMetadata(field.getDataType());
                    sourceColumns[column] = physical.getFieldsCount();
                    physical.addFields(field);
                }
            }
            this.physicalSchema = physical.build();
        }

        @Override
        public boolean hasNext() {
            if (done) {
                return false;
            }
            try {
                if (input == null) {
                    input = Objects.requireNonNull(parquet
                        ? scanFileReader.readParquetFiles(scanFiles, physicalSchema, allocator)
                        : readFilesSerially(scanFiles,
                            file -> scanFileReader.readJson(file, physicalSchema, allocator)),
                        "scan reader returned null");
                }
                if (input.hasNext()) return true;
                close();
                return false;
            } catch (RuntimeException | Error failure) {
                closeSuppressing(failure);
                throw failure;
            }
        }

        @Override
        public VectorSchemaRoot next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            try {
                ScanFileBatch tagged = input.next();
                while (fileIndex < scanFiles.size()
                        && !scanFiles.get(fileIndex).equals(tagged.file())) {
                    fileIndex++;
                }
                if (fileIndex == scanFiles.size()) {
                    tagged.batch().close();
                    throw new IllegalStateException(
                        "Scan reader returned a file out of input order or not in the scan");
                }
                filePath = tagged.file().getMeta().getLocation();
                return toArrow(tagged.batch());
            } catch (RuntimeException | Error failure) {
                closeSuppressing(failure);
                throw failure;
            }
        }

        private VectorSchemaRoot toArrow(VectorSchemaRoot physical) {
            if (physicalSchema.getFieldsCount() == schema.getFieldsCount()) {
                return physical;
            }
            try (physical) {
                List<Field> outputFields = new ArrayList<>(schema.getFieldsCount());
                for (int column = 0; column < sourceColumns.length; column++) {
                    outputFields.add(sourceColumns[column] == GENERATED_FILE_PATH_COLUMN
                        ? filePathField(schema.getFields(column))
                        : physical.getSchema().getFields().get(sourceColumns[column]));
                }
                var output = VectorSchemaRoot.create(
                    new org.apache.arrow.vector.types.pojo.Schema(outputFields), allocator);
                try {
                    byte[] pathBytes = filePath.getBytes(StandardCharsets.UTF_8);
                    for (int column = 0; column < sourceColumns.length; column++) {
                        if (sourceColumns[column] == GENERATED_FILE_PATH_COLUMN) {
                            var vector = (VarCharVector) output.getVector(column);
                            vector.allocateNew();
                            for (int row = 0; row < physical.getRowCount(); row++) {
                                vector.setSafe(row, pathBytes);
                            }
                        } else {
                            // Transfer buffers so physical values are copied only once.
                            physical.getVector(sourceColumns[column])
                                .makeTransferPair(output.getVector(column)).transfer();
                        }
                    }
                    output.setRowCount(physical.getRowCount());
                    return output;
                } catch (RuntimeException | Error failure) {
                    output.close();
                    throw failure;
                }
            }
        }

        private Field filePathField(Schema.StructField field) {
            Map<String, String> metadata = new HashMap<>();
            field.getMetadataMap().forEach((key, value) -> metadata.put(key,
                switch (value.getValueCase()) {
                    case NUMBER -> Long.toString(value.getNumber());
                    case STRING -> value.getString();
                    case BOOLEAN -> Boolean.toString(value.getBoolean());
                    case OTHER_JSON -> value.getOtherJson();
                    case VALUE_NOT_SET -> "null";
                }));
            return new Field(field.getName(),
                new FieldType(field.getNullable(), ArrowType.Utf8.INSTANCE, null, metadata),
                List.of());
        }

        @Override
        public void close() {
            if (!done) {
                done = true;
                closeInput();
            }
        }

        private void closeInput() {
            var current = input;
            input = null;
            if (current != null) {
                current.close();
            }
        }

        private void closeSuppressing(Throwable failure) {
            try {
                close();
            } catch (RuntimeException | Error closeFailure) {
                failure.addSuppressed(closeFailure);
            }
        }
    }
}
