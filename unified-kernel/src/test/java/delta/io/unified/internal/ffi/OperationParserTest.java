package delta.io.unified.internal.ffi;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import io.delta.kernel.proto.operation.OperationOuterClass.Operation;
import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ValuesNode;
import io.delta.kernel.proto.schema.Schema.ArrayType;
import io.delta.kernel.proto.schema.Schema.DataType;
import io.delta.kernel.proto.schema.Schema.PrimitiveType;
import io.delta.kernel.proto.schema.Schema.SimplePrimitiveType;
import io.delta.kernel.proto.schema.Schema.StructField;
import io.delta.kernel.proto.schema.Schema.StructType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OperationParserTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void schemaAt1000RecursionLevelsRoundTrips(boolean directBuffer) throws Exception {
        // The operation envelope, 330 structs, and leaf array require exactly 1000 levels.
        Operation operation = operationWithNestedStructsAndArray(330);
        byte[] bytes = operation.toByteArray();
        CodedInputStream lowerLimitInput = input(bytes, directBuffer);
        lowerLimitInput.setRecursionLimit(999);
        InvalidProtocolBufferException error = assertThrows(
            InvalidProtocolBufferException.class, () -> Operation.parseFrom(lowerLimitInput));
        assertTrue(error.getMessage().contains("too many levels of nesting"));
        assertEquals(operation, OperationParser.parse(input(bytes, directBuffer)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void schemaBeyondRaisedLimitIsRejected(boolean directBuffer) {
        byte[] bytes = operationWithNestedStructsAndArray(331).toByteArray();
        InvalidProtocolBufferException error = assertThrows(
            InvalidProtocolBufferException.class,
            () -> OperationParser.parse(input(bytes, directBuffer)));
        assertTrue(error.getMessage().contains("too many levels of nesting"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void malformedOperationIsRejected(boolean directBuffer) {
        byte[] bytes = {(byte) 0x12, (byte) 0x01};
        assertThrows(InvalidProtocolBufferException.class,
            () -> OperationParser.parse(input(bytes, directBuffer)));
    }

    private static CodedInputStream input(byte[] bytes, boolean directBuffer) {
        if (!directBuffer) {
            return CodedInputStream.newInstance(bytes);
        }
        ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length);
        buffer.put(bytes).flip();
        return CodedInputStream.newInstance(buffer);
    }

    private static Operation operationWithNestedStructsAndArray(int depth) {
        DataType type = DataType.newBuilder().setPrimitive(
            PrimitiveType.newBuilder().setSimple(
                SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER)).build();
        type = DataType.newBuilder().setArray(
            ArrayType.newBuilder().setElementType(type).setContainsNull(true)).build();
        for (int level = 0; level < depth; level++) {
            type = DataType.newBuilder().setStruct(StructType.newBuilder().addFields(
                StructField.newBuilder().setName("level_" + level)
                    .setDataType(type).setNullable(true))).build();
        }
        StructType schema = StructType.newBuilder().addFields(
            StructField.newBuilder().setName("nested").setDataType(type).setNullable(true)).build();
        return Operation.newBuilder().setQueryPlan(Plan.newBuilder().addNodes(
            PlanNode.newBuilder().setOp(
                Operator.newBuilder().setValues(ValuesNode.newBuilder().setSchema(schema)))))
            .build();
    }
}
