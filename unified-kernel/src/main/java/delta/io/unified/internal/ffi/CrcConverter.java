package delta.io.unified.internal.ffi;

import delta.io.unified.Snapshot.DomainMetadata;
import delta.io.unified.snapshot.SetTransaction;
import delta.io.unified.snapshot.Crc;
import delta.io.unified.Snapshot.FileSizeHistogram;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import java.util.List;
import java.util.Optional;

import delta.io.unified.internal.ffi.bindings.FfiCrc;
import delta.io.unified.internal.ffi.bindings.FfiAdd;
import delta.io.unified.internal.ffi.bindings.FfiDeletedRecordCountsHistogram;
import delta.io.unified.internal.ffi.bindings.FfiDomainMetadata;
import delta.io.unified.internal.ffi.bindings.FfiDomainMetadataArray;
import delta.io.unified.internal.ffi.bindings.FfiDomainMetadataState;
import delta.io.unified.internal.ffi.bindings.FfiDomainMetadataStateKind;
import delta.io.unified.internal.ffi.bindings.FfiFileSizeHistogram;
import delta.io.unified.internal.ffi.bindings.FfiFileStatsState;
import delta.io.unified.internal.ffi.bindings.FfiFileStatsStateKind;
import delta.io.unified.internal.ffi.bindings.FfiSetTransaction;
import delta.io.unified.internal.ffi.bindings.FfiSetTransactionArray;
import delta.io.unified.internal.ffi.bindings.FfiSetTransactionState;
import delta.io.unified.internal.ffi.bindings.FfiSetTransactionStateKind;
import delta.io.unified.internal.ffi.bindings.FfiScope;

/** Converts Kernel CRC values to generated ABI structs. */
public final class CrcConverter {
    private CrcConverter() {}

    /** Copies the CRC state before the native export callback returns. */
    public static Crc fromFfi(FfiCrc value) {
        Runtime runtime = value.getRuntime();
        Crc.FileStatsState stats;
        switch (value.file_stats_state.kind.get()) {
            case FfiFileStatsStateKind.FfiFileStatsStateKindComplete:
                stats = Crc.FileStatsState.complete(
                    value.file_stats_state.file_stats.num_files.get(),
                    value.file_stats_state.file_stats.table_size_bytes.get(),
                    Optional.ofNullable(value.file_stats_state.file_size_histogram.get())
                        .map(pointer -> {
                            FfiFileSizeHistogram histogram = FfiConverterUtils.readStruct(
                                new FfiFileSizeHistogram(runtime), pointer);
                            return FileSizeHistogram.fromArrays(
                                FfiConverterUtils.readLongs(histogram.sorted_bin_boundaries),
                                FfiConverterUtils.readLongs(histogram.file_counts),
                                FfiConverterUtils.readLongs(histogram.total_bytes));
                        }));
                break;
            case FfiFileStatsStateKind.FfiFileStatsStateKindIndeterminate:
                stats = Crc.FileStatsState.indeterminate();
                break;
            default:
                throw new IllegalArgumentException("invalid native file-stats state");
        }
        Crc.CollectionStateKind transactionsKind;
        switch (value.set_transaction_state.kind.get()) {
            case FfiSetTransactionStateKind.FfiSetTransactionStateKindComplete:
                transactionsKind = Crc.CollectionStateKind.COMPLETE;
                break;
            case FfiSetTransactionStateKind.FfiSetTransactionStateKindPartial:
                transactionsKind = Crc.CollectionStateKind.PARTIAL;
                break;
            default:
                throw new IllegalArgumentException("invalid native transaction state");
        }
        Crc.CollectionStateKind domainsKind;
        switch (value.domain_metadata_state.kind.get()) {
            case FfiDomainMetadataStateKind.FfiDomainMetadataStateKindComplete:
                domainsKind = Crc.CollectionStateKind.COMPLETE;
                break;
            case FfiDomainMetadataStateKind.FfiDomainMetadataStateKindPartial:
                domainsKind = Crc.CollectionStateKind.PARTIAL;
                break;
            default:
                throw new IllegalArgumentException("invalid native domain-metadata state");
        }
        return Crc.builder(value.version.get())
            .withMetadata(MetadataConverter.fromFfi(value.metadata))
            .withProtocol(ProtocolConverter.fromFfi(value.protocol))
            .withFileStats(stats)
            .withInCommitTimestamp(FfiConverterUtils.readOptionalLong(value.in_commit_timestamp))
            .withSetTransactions(new Crc.SetTransactionState(
                transactionsKind, FfiConverterUtils.readArray(
                    value.set_transaction_state.transactions.ptr.get(),
                    value.set_transaction_state.transactions.len.get(),
                    () -> new FfiSetTransaction(runtime), CrcConverter::fromFfi)))
            .withDomainMetadata(new Crc.DomainMetadataState(
                domainsKind, FfiConverterUtils.readArray(
                    value.domain_metadata_state.domain_metadata.ptr.get(),
                    value.domain_metadata_state.domain_metadata.len.get(),
                    () -> new FfiDomainMetadata(runtime), CrcConverter::fromFfi)))
            .withTransactionId(FfiConverterUtils.readOptionalString(value.txn_id))
            .withAllFiles(FfiConverterUtils.isSome(value.all_files.tag.get())
                ? Optional.of(FfiConverterUtils.readArray(
                    value.all_files.some.ptr.get(), value.all_files.some.len.get(),
                    () -> new FfiAdd(runtime), AddConverter::fromFfi))
                : Optional.empty())
            .withNumDeletedRecords(FfiConverterUtils.readOptionalLong(value.num_deleted_records))
            .withNumDeletionVectors(
                FfiConverterUtils.readOptionalLong(value.num_deletion_vectors))
            .withDeletedRecordCountsHistogram(
                Optional.ofNullable(value.deleted_record_counts_histogram.get()).map(pointer -> {
                    FfiDeletedRecordCountsHistogram histogram = FfiConverterUtils.readStruct(
                        new FfiDeletedRecordCountsHistogram(runtime), pointer);
                    return new Crc.DeletedRecordCountsHistogram(
                        FfiConverterUtils.readLongs(histogram.deleted_record_counts));
                }))
            .build();
    }

    static SetTransaction fromFfi(FfiSetTransaction value) {
        return new SetTransaction(
            FfiConverterUtils.readString(value.app_id), value.version.get(),
            FfiConverterUtils.readOptionalLong(value.last_updated).stream().boxed().findFirst());
    }

    static DomainMetadata fromFfi(FfiDomainMetadata value) {
        return new DomainMetadata(
            FfiConverterUtils.readString(value.domain),
            FfiConverterUtils.readString(value.configuration), value.removed.get() != 0);
    }

    /** Packs CRC state into storage owned by the supplied scope. */
    public static FfiCrc toFfi(FfiScope scope, Runtime runtime, Crc crc) {
        FfiCrc out = FfiConverterUtils.allocate(scope, new FfiCrc(runtime));
        out.version.set(crc.getVersion());
        MetadataConverter.write(scope, runtime, out.metadata, crc.getMetadata());
        ProtocolConverter.write(scope, runtime, out.protocol, crc.getProtocol());
        writeFileStats(scope, runtime, out.file_stats_state, crc.getFileStatsState());
        FfiConverterUtils.writeOptionalLong(
            out.in_commit_timestamp, crc.getInCommitTimestamp());
        writeTransactions(scope, runtime, out.set_transaction_state, crc.getSetTransactionState());
        writeDomainMetadata(
            scope, runtime, out.domain_metadata_state, crc.getDomainMetadataState());
        FfiConverterUtils.writeOptionalString(scope, out.txn_id, crc.getTxnId());
        out.all_files.tag.set(crc.getAllFiles().isPresent()
            ? FfiConverterUtils.OPTIONAL_SOME : FfiConverterUtils.OPTIONAL_NONE);
        crc.getAllFiles().ifPresent(files -> {
            out.all_files.some.ptr.set(AddConverter.pack(scope, runtime, files));
            out.all_files.some.len.set(files.size());
        });
        FfiConverterUtils.writeOptionalLong(
            out.num_deleted_records, crc.getNumDeletedRecords());
        FfiConverterUtils.writeOptionalLong(
            out.num_deletion_vectors, crc.getNumDeletionVectors());
        out.deleted_record_counts_histogram.set(
            crc.getDeletedRecordCountsHistogram()
                .map(value -> toFfi(scope, runtime, value))
                .map(Struct::getMemory)
                .orElse(null));
        return out;
    }

    private static void writeFileStats(
            FfiScope scope,
            Runtime runtime,
            FfiFileStatsState out,
            Crc.FileStatsState state) {
        boolean complete = state.getKind() == Crc.FileStatsStateKind.COMPLETE;
        out.kind.set(
            complete
                ? FfiFileStatsStateKind.FfiFileStatsStateKindComplete
                : FfiFileStatsStateKind.FfiFileStatsStateKindIndeterminate);
        if (!complete) {
            return;
        }
        out.file_stats.num_files.set(state.getNumFiles());
        out.file_stats.table_size_bytes.set(state.getTableSizeBytes());
        out.file_size_histogram.set(
            state.getFileSizeHistogram()
                .map(value -> toFfi(scope, runtime, value))
                .map(Struct::getMemory)
                .orElse(null));
    }

    private static void writeTransactions(
            FfiScope scope,
            Runtime runtime,
            FfiSetTransactionState out,
            Crc.SetTransactionState state) {
        out.kind.set(
            state.getKind() == Crc.CollectionStateKind.COMPLETE
                ? FfiSetTransactionStateKind.FfiSetTransactionStateKindComplete
                : FfiSetTransactionStateKind.FfiSetTransactionStateKindPartial);
        writeTransactions(scope, runtime, out.transactions, state.getTransactions());
    }

    private static void writeDomainMetadata(
            FfiScope scope,
            Runtime runtime,
            FfiDomainMetadataState out,
            Crc.DomainMetadataState state) {
        out.kind.set(
            state.getKind() == Crc.CollectionStateKind.COMPLETE
                ? FfiDomainMetadataStateKind.FfiDomainMetadataStateKindComplete
                : FfiDomainMetadataStateKind.FfiDomainMetadataStateKindPartial);
        writeDomainMetadata(scope, runtime, out.domain_metadata, state.getDomainMetadata());
    }

    private static FfiFileSizeHistogram toFfi(
            FfiScope scope, Runtime runtime, FileSizeHistogram histogram) {
        FfiFileSizeHistogram out =
            FfiConverterUtils.allocate(scope, new FfiFileSizeHistogram(runtime));
        FfiConverterUtils.writeLongs(
            scope, out.sorted_bin_boundaries,
            histogram.sortedBinBoundariesArray());
        FfiConverterUtils.writeLongs(scope, out.file_counts,
            histogram.fileCountsArray());
        FfiConverterUtils.writeLongs(scope, out.total_bytes,
            histogram.totalBytesArray());
        return out;
    }

    private static FfiDeletedRecordCountsHistogram toFfi(
            FfiScope scope,
            Runtime runtime,
            Crc.DeletedRecordCountsHistogram histogram) {
        FfiDeletedRecordCountsHistogram out =
            FfiConverterUtils.allocate(
                scope, new FfiDeletedRecordCountsHistogram(runtime));
        FfiConverterUtils.writeLongs(
            scope, out.deleted_record_counts, histogram.getDeletedRecordCounts());
        return out;
    }

    private static void writeTransactions(
            FfiScope scope,
            Runtime runtime,
            FfiSetTransactionArray out,
            List<SetTransaction> transactions) {
        Pointer memory = FfiConverterUtils.packArray(
            scope, transactions, () -> new FfiSetTransaction(runtime),
            (row, transaction) -> writeTransaction(scope, row, transaction));
        FfiConverterUtils.writeArray(out, memory, transactions.size());
    }

    static void writeTransaction(
            FfiScope scope, FfiSetTransaction out, SetTransaction transaction) {
        FfiConverterUtils.writeValueString(scope, out.app_id, transaction.appId());
        out.version.set(transaction.version());
        FfiConverterUtils.writeOptionalLong(out.last_updated, transaction.lastUpdated());
    }

    private static void writeDomainMetadata(
            FfiScope scope,
            Runtime runtime,
            FfiDomainMetadataArray out,
            List<DomainMetadata> domains) {
        Pointer memory = FfiConverterUtils.packArray(
            scope, domains, () -> new FfiDomainMetadata(runtime),
            (row, domain) -> writeDomainMetadata(scope, row, domain));
        FfiConverterUtils.writeArray(out, memory, domains.size());
    }

    static void writeDomainMetadata(
            FfiScope scope, FfiDomainMetadata out, DomainMetadata domain) {
        FfiConverterUtils.writeValueString(scope, out.domain, domain.domain());
        FfiConverterUtils.writeValueString(
            scope, out.configuration, domain.configuration());
        out.removed.set(domain.removed() ? 1 : 0);
    }
}
