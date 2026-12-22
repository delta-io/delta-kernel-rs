package delta.io.unified.executor;

import java.io.IOException;

import io.delta.kernel.proto.schema.Schema;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopStreams;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_BINARY;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_BOOLEAN;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_BYTE;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_DATE;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_DOUBLE;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_FLOAT;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_SHORT;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP;
import static io.delta.kernel.proto.schema.Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ;
import static org.apache.parquet.format.converter.ParquetMetadataConverter.SKIP_ROW_GROUPS;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;

/**
 * Reads footer schemas through a caller-supplied Hadoop filesystem.
 * Closes streams it opens, but leaves the borrowed filesystem open.
 */
final class HadoopParquetFooter {
    private HadoopParquetFooter() {}

    static Schema.StructType read(FileSystem fs, Path path, long length) throws IOException {
        InputFile file = new InputFile() {
            @Override
            public long getLength() {
                return length;
            }

            @Override
            public SeekableInputStream newStream() throws IOException {
                return HadoopStreams.wrap(fs.open(path));
            }

            @Override
            public String toString() {
                return path.toString();
            }
        };
        var options = ParquetReadOptions.builder().withMetadataFilter(SKIP_ROW_GROUPS).build();
        ParquetMetadata metadata;
        try (var input = file.newStream()) {
            try {
                metadata = ParquetFileReader.readFooter(file, options, input);
            } catch (RuntimeException failure) {
                throw new IOException("Failed to read Parquet footer: " + path, failure);
            }
        }
        return struct(metadata.getFileMetaData().getSchema());
    }

    private static Schema.StructType struct(GroupType group) {
        var result = Schema.StructType.newBuilder();
        for (Type field : group.getFields()) {
            Schema.DataType type = dataType(field);
            if (field.isRepetition(REPEATED)) {
                type = array(type, false);
            }
            var converted = Schema.StructField.newBuilder().setName(field.getName())
                .setNullable(field.isRepetition(OPTIONAL)).setDataType(type);
            if (field.getId() != null) {
                converted.putMetadata("parquet.field.id",
                    Schema.MetadataValue.newBuilder().setNumber(field.getId().intValue()).build());
            }
            result.addFields(converted);
        }
        return result.build();
    }

    private static Schema.DataType dataType(Type type) {
        if (type.isPrimitive()) {
            return primitive(type.asPrimitiveType());
        }
        GroupType group = type.asGroupType();
        var logical = group.getLogicalTypeAnnotation();
        if (logical instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation) {
            require(group.getFieldCount() == 1, type);
            Type repeated = group.getType(0);
            require(repeated.isRepetition(REPEATED), type);
            // Parquet permits legacy two-level lists and groups that themselves are elements.
            Type element = repeated;
            if (!repeated.isPrimitive() && repeated.asGroupType().getFieldCount() == 1
                    && !repeated.getName().equals("array")
                    && !repeated.getName().equals(group.getName() + "_tuple")) {
                element = repeated.asGroupType().getType(0);
                require(!element.isRepetition(REPEATED), type);
            }
            return array(dataType(element), element.isRepetition(OPTIONAL));
        }
        if (logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation) {
            require(group.getFieldCount() == 1 && !group.getType(0).isPrimitive(), type);
            GroupType entry = group.getType(0).asGroupType();
            require(entry.isRepetition(REPEATED) && entry.getFieldCount() == 2, type);
            Type key = entry.getType(0);
            Type value = entry.getType(1);
            require(key.isRepetition(REQUIRED) && !value.isRepetition(REPEATED), type);
            return Schema.DataType.newBuilder().setMap(Schema.MapType.newBuilder()
                .setKeyType(dataType(key)).setValueType(dataType(value))
                .setValueContainsNull(value.isRepetition(OPTIONAL))).build();
        }
        if (logical != null) {
            throw unsupported(type);
        }
        return Schema.DataType.newBuilder().setStruct(struct(group)).build();
    }

    private static Schema.DataType array(Schema.DataType element, boolean nullable) {
        return Schema.DataType.newBuilder().setArray(Schema.ArrayType.newBuilder()
            .setElementType(element).setContainsNull(nullable)).build();
    }

    private static Schema.DataType primitive(PrimitiveType type) {
        var logical = type.getLogicalTypeAnnotation();
        if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal) {
            require(decimal.getPrecision() <= 38 && decimal.getScale() >= 0, type);
            return Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
                .setDecimal(Schema.DecimalType.newBuilder().setPrecision(decimal.getPrecision())
                    .setScale(decimal.getScale()))).build();
        }
        if (logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation
                || logical instanceof LogicalTypeAnnotation.EnumLogicalTypeAnnotation) {
            return simple(SIMPLE_PRIMITIVE_TYPE_STRING);
        }
        if (logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
            return simple(SIMPLE_PRIMITIVE_TYPE_DATE);
        }
        if (logical instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestamp) {
            return simple(timestamp.isAdjustedToUTC() ? SIMPLE_PRIMITIVE_TYPE_TIMESTAMP
                : SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ);
        }
        if (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation integer) {
            require(integer.isSigned(), type);
            return simple(switch (integer.getBitWidth()) {
                case 8 -> SIMPLE_PRIMITIVE_TYPE_BYTE;
                case 16 -> SIMPLE_PRIMITIVE_TYPE_SHORT;
                case 32 -> SIMPLE_PRIMITIVE_TYPE_INTEGER;
                case 64 -> SIMPLE_PRIMITIVE_TYPE_LONG;
                default -> throw unsupported(type);
            });
        }
        if (logical != null) {
            throw unsupported(type);
        }
        return simple(switch (type.getPrimitiveTypeName()) {
            case BOOLEAN -> SIMPLE_PRIMITIVE_TYPE_BOOLEAN;
            case INT32 -> SIMPLE_PRIMITIVE_TYPE_INTEGER;
            case INT64 -> SIMPLE_PRIMITIVE_TYPE_LONG;
            case INT96 -> SIMPLE_PRIMITIVE_TYPE_TIMESTAMP;
            case FLOAT -> SIMPLE_PRIMITIVE_TYPE_FLOAT;
            case DOUBLE -> SIMPLE_PRIMITIVE_TYPE_DOUBLE;
            case BINARY, FIXED_LEN_BYTE_ARRAY -> SIMPLE_PRIMITIVE_TYPE_BINARY;
        });
    }

    private static Schema.DataType simple(Schema.SimplePrimitiveType type) {
        return Schema.DataType.newBuilder()
            .setPrimitive(Schema.PrimitiveType.newBuilder().setSimple(type)).build();
    }

    private static void require(boolean valid, Type type) {
        if (!valid) {
            throw unsupported(type);
        }
    }

    private static UnsupportedOperationException unsupported(Type type) {
        return new UnsupportedOperationException("Unsupported Parquet footer type: " + type);
    }
}
