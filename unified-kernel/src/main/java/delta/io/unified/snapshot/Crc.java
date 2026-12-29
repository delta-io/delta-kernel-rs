package delta.io.unified.snapshot;

import delta.io.unified.Snapshot.DomainMetadata;
import delta.io.unified.Snapshot.Protocol;
import delta.io.unified.Snapshot.FileSizeHistogram;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import static delta.io.unified.internal.ValueChecks.immutableList;
import static delta.io.unified.internal.ValueChecks.nonNullOptional;

/** Complete semantic CRC state at one table version. */
public final class Crc {
    /** Whether aggregate file statistics cover the complete snapshot. */
    public enum FileStatsStateKind { COMPLETE, INDETERMINATE }
    /** Whether the captured action collection is complete. */
    public enum CollectionStateKind { COMPLETE, PARTIAL }

    /** File statistics and their completeness at the CRC version. */
    public static final class FileStatsState {
        private final FileStatsStateKind kind;
        private final long tableSizeBytes;
        private final long numFiles;
        private final Optional<FileSizeHistogram> fileSizeHistogram;

        private FileStatsState(
                FileStatsStateKind kind,
                long tableSizeBytes,
                long numFiles,
                Optional<FileSizeHistogram> fileSizeHistogram) {
            this.kind = Objects.requireNonNull(kind, "kind");
            this.tableSizeBytes = tableSizeBytes;
            this.numFiles = numFiles;
            this.fileSizeHistogram = nonNullOptional(fileSizeHistogram, "fileSizeHistogram");
        }

        /** Captures complete file totals and an optional size histogram. */
        public static FileStatsState complete(
                long numFiles,
                long tableSizeBytes,
                Optional<FileSizeHistogram> fileSizeHistogram) {
            return new FileStatsState(
                FileStatsStateKind.COMPLETE, tableSizeBytes, numFiles, fileSizeHistogram);
        }

        /** Records that aggregate file totals are not known. */
        public static FileStatsState indeterminate() {
            return new FileStatsState(
                FileStatsStateKind.INDETERMINATE, 0L, 0L, Optional.empty());
        }

        /** Whether the totals are complete or indeterminate. */
        public FileStatsStateKind getKind() { return kind; }
        /** Total live-file bytes when the state is complete. */
        public long getTableSizeBytes() { return tableSizeBytes; }
        /** Number of live files when the state is complete. */
        public long getNumFiles() { return numFiles; }
        /** Optional immutable histogram accompanying complete file totals. */
        public Optional<FileSizeHistogram> getFileSizeHistogram() {
            return fileSizeHistogram;
        }
    }

    /** SetTransaction actions and whether the collection is complete. */
    public static final class SetTransactionState {
        private final CollectionStateKind kind;
        private final List<SetTransaction> transactions;

        /** Copies the transaction collection with its completeness marker. */
        public SetTransactionState(
                CollectionStateKind kind, List<SetTransaction> transactions) {
            this.kind = Objects.requireNonNull(kind, "kind");
            this.transactions = immutableList(transactions, "transactions");
        }

        /** Whether replay is needed to complete this collection. */
        public CollectionStateKind getKind() { return kind; }
        /** Immutable application transaction actions captured in the CRC. */
        public List<SetTransaction> getTransactions() { return transactions; }
    }

    /** DomainMetadata actions and whether the collection is complete. */
    public static final class DomainMetadataState {
        private final CollectionStateKind kind;
        private final List<DomainMetadata> domainMetadata;

        /** Copies the domain collection with its completeness marker. */
        public DomainMetadataState(
                CollectionStateKind kind, List<DomainMetadata> domainMetadata) {
            this.kind = Objects.requireNonNull(kind, "kind");
            this.domainMetadata = immutableList(domainMetadata, "domainMetadata");
        }

        /** Whether replay is needed to complete this collection. */
        public CollectionStateKind getKind() { return kind; }
        /** Immutable domain actions captured in the CRC. */
        public List<DomainMetadata> getDomainMetadata() { return domainMetadata; }
    }

    /** Deleted-record-count histogram state from a CRC. */
    public static final class DeletedRecordCountsHistogram {
        private final long[] deletedRecordCounts;

        /** Copies the supplied histogram so callers cannot mutate retained state. */
        public DeletedRecordCountsHistogram(long[] deletedRecordCounts) {
            this.deletedRecordCounts = Arrays.copyOf(
                Objects.requireNonNull(deletedRecordCounts, "deletedRecordCounts"),
                deletedRecordCounts.length);
        }

        /** Returns a defensive copy of the captured histogram. */
        public long[] getDeletedRecordCounts() {
            return Arrays.copyOf(deletedRecordCounts, deletedRecordCounts.length);
        }
    }

    private final long version;
    private final Metadata metadata;
    private final Protocol protocol;
    private final FileStatsState fileStatsState;
    private final OptionalLong inCommitTimestamp;
    private final SetTransactionState setTransactionState;
    private final DomainMetadataState domainMetadataState;
    private final Optional<String> txnId;
    private final Optional<List<Add>> allFiles;
    private final OptionalLong numDeletedRecords;
    private final OptionalLong numDeletionVectors;
    private final Optional<DeletedRecordCountsHistogram> deletedRecordCountsHistogram;

    private Crc(Builder builder) {
        this.version = builder.version;
        this.metadata = Objects.requireNonNull(builder.metadata, "metadata");
        this.protocol = Objects.requireNonNull(builder.protocol, "protocol");
        this.fileStatsState = Objects.requireNonNull(builder.fileStatsState, "fileStatsState");
        this.inCommitTimestamp = builder.inCommitTimestamp;
        this.setTransactionState =
            Objects.requireNonNull(builder.setTransactionState, "setTransactionState");
        this.domainMetadataState =
            Objects.requireNonNull(builder.domainMetadataState, "domainMetadataState");
        this.txnId = nonNullOptional(builder.txnId, "txnId");
        this.allFiles = builder.allFiles.map(List::copyOf);
        this.numDeletedRecords = builder.numDeletedRecords;
        this.numDeletionVectors = builder.numDeletionVectors;
        this.deletedRecordCountsHistogram = nonNullOptional(
            builder.deletedRecordCountsHistogram, "deletedRecordCountsHistogram");
    }

    /** Starts CRC construction for the supplied table version. */
    public static Builder builder(long version) { return new Builder(version); }
    /** Table version described by this CRC. */
    public long getVersion() { return version; }
    /** Metadata action at the CRC version, including original schema JSON. */
    public Metadata getMetadata() { return metadata; }
    /** Protocol at the CRC version. */
    public Protocol getProtocol() { return protocol; }
    /** Aggregate file totals and their completeness. */
    public FileStatsState getFileStatsState() { return fileStatsState; }
    /** In-commit timestamp when supplied by the CRC. */
    public OptionalLong getInCommitTimestamp() { return inCommitTimestamp; }
    /** Captured application transactions and their completeness. */
    public SetTransactionState getSetTransactionState() { return setTransactionState; }
    /** Captured domain actions and their completeness. */
    public DomainMetadataState getDomainMetadataState() { return domainMetadataState; }
    /** Optional transaction identifier recorded in the CRC. */
    public Optional<String> getTxnId() { return txnId; }
    /** All live files when captured, preserving absent versus present-empty state. */
    public Optional<List<Add>> getAllFiles() { return allFiles; }
    /** Deleted-record total when captured. */
    public OptionalLong getNumDeletedRecords() { return numDeletedRecords; }
    /** Deletion-vector total when captured. */
    public OptionalLong getNumDeletionVectors() { return numDeletionVectors; }
    /** Deleted-record histogram when captured. */
    public Optional<DeletedRecordCountsHistogram> getDeletedRecordCountsHistogram() {
        return deletedRecordCountsHistogram;
    }

    /** Builder for CRC state. */
    public static final class Builder {
        private final long version;
        private Metadata metadata;
        private Protocol protocol;
        private FileStatsState fileStatsState;
        private OptionalLong inCommitTimestamp = OptionalLong.empty();
        private SetTransactionState setTransactionState;
        private DomainMetadataState domainMetadataState;
        private Optional<String> txnId = Optional.empty();
        private Optional<List<Add>> allFiles = Optional.empty();
        private OptionalLong numDeletedRecords = OptionalLong.empty();
        private OptionalLong numDeletionVectors = OptionalLong.empty();
        private Optional<DeletedRecordCountsHistogram> deletedRecordCountsHistogram =
            Optional.empty();

        private Builder(long version) { this.version = version; }

        /** Supplies metadata for this CRC version. */
        public Builder withMetadata(Metadata value) {
            metadata = Objects.requireNonNull(value, "metadata");
            return this;
        }

        /** Supplies protocol for this CRC version. */
        public Builder withProtocol(Protocol value) {
            protocol = Objects.requireNonNull(value, "protocol");
            return this;
        }

        /** Supplies file totals and their completeness marker. */
        public Builder withFileStats(FileStatsState value) {
            fileStatsState = Objects.requireNonNull(value, "fileStatsState");
            return this;
        }

        /** Preserves presence or absence of the in-commit timestamp. */
        public Builder withInCommitTimestamp(OptionalLong value) {
            inCommitTimestamp = Objects.requireNonNull(value, "inCommitTimestamp");
            return this;
        }

        /** Supplies captured application transactions and their completeness. */
        public Builder withSetTransactions(SetTransactionState value) {
            setTransactionState = Objects.requireNonNull(value, "setTransactionState");
            return this;
        }

        /** Supplies captured domain actions and their completeness. */
        public Builder withDomainMetadata(DomainMetadataState value) {
            domainMetadataState = Objects.requireNonNull(value, "domainMetadataState");
            return this;
        }

        /** Preserves presence or absence of the transaction identifier. */
        public Builder withTransactionId(Optional<String> value) {
            txnId = nonNullOptional(value, "txnId");
            return this;
        }

        /** Preserves presence or absence of the deleted-record total. */
        public Builder withNumDeletedRecords(OptionalLong value) {
            numDeletedRecords = Objects.requireNonNull(value, "numDeletedRecords");
            return this;
        }

        /** Preserves presence or absence of the deletion-vector total. */
        public Builder withNumDeletionVectors(OptionalLong value) {
            numDeletionVectors = Objects.requireNonNull(value, "numDeletionVectors");
            return this;
        }

        /** Preserves presence or absence of the deleted-record histogram. */
        public Builder withDeletedRecordCountsHistogram(
                Optional<DeletedRecordCountsHistogram> value) {
            deletedRecordCountsHistogram =
                nonNullOptional(value, "deletedRecordCountsHistogram");
            return this;
        }

        /** Supplies the optional complete file list retained in this CRC. */
        public Builder withAllFiles(Optional<List<Add>> value) {
            allFiles = Objects.requireNonNull(value, "allFiles");
            return this;
        }

        /** Creates immutable CRC state and requires metadata, protocol, and completeness states. */
        public Crc build() { return new Crc(this); }
    }

}
