package delta.io.unified.internal.ffi;

import delta.io.unified.Snapshot.Protocol;

import jnr.ffi.Runtime;

import java.util.Collections;
import java.util.LinkedHashSet;

import delta.io.unified.internal.ffi.bindings.FfiProtocol;
import delta.io.unified.internal.ffi.bindings.FfiScope;

/** Converts protocol actions between Java values and generated ABI structs. */
public final class ProtocolConverter {
    private ProtocolConverter() {}

    /** Copies a borrowed protocol action into immutable Java values. */
    public static Protocol fromFfi(FfiProtocol value) {
        return new Protocol(
            value.min_reader_version.get(), value.min_writer_version.get(),
            FfiConverterUtils.isSome(value.reader_features.tag.get())
                ? new LinkedHashSet<>(FfiConverterUtils.readStrings(value.reader_features.some))
                : Collections.emptySet(),
            FfiConverterUtils.isSome(value.writer_features.tag.get())
                ? new LinkedHashSet<>(FfiConverterUtils.readStrings(value.writer_features.some))
                : Collections.emptySet());
    }

    /** Packs the protocol into storage owned by the supplied scope. */
    public static void write(
            FfiScope scope, Runtime runtime, FfiProtocol out, Protocol protocol) {
        out.min_reader_version.set(protocol.minReaderVersion());
        out.min_writer_version.set(protocol.minWriterVersion());
        FfiConverterUtils.writeOptionalStrings(
            scope,
            runtime,
            out.reader_features,
            protocol.minReaderVersion() >= 3,
            protocol.readerFeatures());
        FfiConverterUtils.writeOptionalStrings(
            scope,
            runtime,
            out.writer_features,
            protocol.minWriterVersion() >= 7,
            protocol.writerFeatures());
    }
}
