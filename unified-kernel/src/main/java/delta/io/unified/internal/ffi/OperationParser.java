package delta.io.unified.internal.ffi;

import com.google.protobuf.CodedInputStream;
import io.delta.kernel.proto.operation.OperationOuterClass.Operation;

import java.io.IOException;

/** Decodes kernel operations with a finite nesting limit for deeply nested schemas. */
final class OperationParser {
    private OperationParser() {}

    static Operation parse(CodedInputStream input) throws IOException {
        input.setRecursionLimit(1000);
        return Operation.parseFrom(input);
    }
}
