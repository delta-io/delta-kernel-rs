package delta.io.unified.internal.ffi;

import delta.io.unified.DeletionVectorDescriptor;
import delta.io.unified.FileMeta;
import delta.io.unified.PublicationWatermark;
import delta.io.unified.Snapshot.DomainMetadata;
import delta.io.unified.Snapshot.Protocol;
import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotHint;
import delta.io.unified.SelectedCheckpointType;
import delta.io.unified.SnapshotHintFreshness;
import delta.io.unified.internal.ffi.bindings.FfiAdd;
import delta.io.unified.internal.ffi.bindings.FfiCheckpointMetadata;
import delta.io.unified.internal.ffi.bindings.FfiCheckpointNonFileAction;
import delta.io.unified.internal.ffi.bindings.FfiCheckpointNonFileAction_Tag;
import delta.io.unified.internal.ffi.bindings.FfiCrc;
import delta.io.unified.internal.ffi.bindings.FfiDeletedRecordCountsHistogram;
import delta.io.unified.internal.ffi.bindings.FfiDeletionVectorDescriptor;
import delta.io.unified.internal.ffi.bindings.FfiDomainMetadata;
import delta.io.unified.internal.ffi.bindings.FfiFileStatsStateKind;
import delta.io.unified.internal.ffi.bindings.FfiLastCheckpoint;
import delta.io.unified.internal.ffi.bindings.FfiLastCheckpointV2;
import delta.io.unified.internal.ffi.bindings.FfiLogPath;
import delta.io.unified.internal.ffi.bindings.FfiMetadata;
import delta.io.unified.internal.ffi.bindings.FfiNullableStringMapEntry;
import delta.io.unified.internal.ffi.bindings.FfiProtocol;
import delta.io.unified.internal.ffi.bindings.FfiPublicationWatermark_Tag;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.FfiSetTransaction;
import delta.io.unified.internal.ffi.bindings.FfiSidecar;
import delta.io.unified.internal.ffi.bindings.FfiSnapshotHint;
import delta.io.unified.internal.ffi.bindings.KernelStringSlice;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiSelectedCheckpointType_Tag;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiStringArray;
import delta.io.unified.snapshot.Add;
import delta.io.unified.snapshot.CheckpointMetadata;
import delta.io.unified.snapshot.CheckpointNonFileAction;
import delta.io.unified.snapshot.Crc;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.LastCheckpointV2;
import delta.io.unified.snapshot.Metadata;
import delta.io.unified.snapshot.SetTransaction;
import delta.io.unified.snapshot.Sidecar;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class SnapshotHintConverterTest {
    private static final Runtime RUNTIME = Runtime.getSystemRuntime();

    @ParameterizedTest
    @ValueSource(strings = {"", "part.parquet", "a\u0000b", "caf\u00e9/part.parquet"})
    void exportedPathStringsCanBeRepacked(String path) {
        SnapshotHint exported;
        try (FfiScope source = FfiScope.confined(RUNTIME)) {
            var input = hint(source);
            var log = allocate(source, new FfiLogPath(RUNTIME));
            string(source, log.location, path);
            input.log_paths.ptr.set(Struct.getMemory(log));
            input.log_paths.len.set(1);

            var crc = allocate(source, new FfiCrc(RUNTIME));
            metadata(source, crc.metadata);
            var add = allocate(source, new FfiAdd(RUNTIME));
            string(source, add.path, path);
            var dv = allocate(source, new FfiDeletionVectorDescriptor(RUNTIME));
            string(source, dv.path_or_inline_dv, path);
            add.deletion_vector.set(Struct.getMemory(dv));
            crc.all_files.some.ptr.set(Struct.getMemory(add));
            crc.all_files.some.len.set(1);
            input.crc.set(Struct.getMemory(crc));

            var checkpoint = allocate(source, new FfiLastCheckpoint(RUNTIME));
            var v2 = allocate(source, new FfiLastCheckpointV2(RUNTIME));
            string(source, v2.path, path);
            var sidecar = allocate(source, new FfiSidecar(RUNTIME));
            string(source, sidecar.path, path);
            v2.sidecar_files.some.ptr.set(Struct.getMemory(sidecar));
            v2.sidecar_files.some.len.set(1);
            checkpoint.v2_checkpoint.set(Struct.getMemory(v2));
            input.last_checkpoint.set(Struct.getMemory(checkpoint));
            exported = SnapshotHintConverter.fromFfi(input);
        }

        try (FfiScope target = FfiScope.confined(RUNTIME)) {
            var packed = SnapshotHintConverter.toFfi(target, RUNTIME, exported);
            var copied = SnapshotHintConverter.fromFfi(packed);
            assertEquals(exported.getLogFiles(), copied.getLogFiles());
            assertEquals(path, copied.getLogFiles().get(0).location());
            assertEquals(exported.getCrc().orElseThrow().getAllFiles(),
                copied.getCrc().orElseThrow().getAllFiles());
            var copiedAdd = copied.getCrc().orElseThrow().getAllFiles().orElseThrow().get(0);
            assertEquals(path, copiedAdd.path());
            assertEquals(path, copiedAdd.deletionVector().orElseThrow().pathOrInlineDv());
            var copiedV2 = copied.getLastCheckpoint().orElseThrow()
                .getV2Checkpoint().orElseThrow();
            assertEquals(path, copiedV2.getPath());
            assertEquals(path, copiedV2.getSidecars().orElseThrow().get(0).getPath());
        }
    }

    @Test
    void metadataConverterPreservesEmptyRequiredValues() {
        var metadata = new Metadata("", Optional.empty(), Optional.empty(), "", Map.of("", ""),
            "", List.of(""), Optional.empty(), Map.of("", ""));
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            var ffi = FfiConverterUtils.allocate(scope, new FfiMetadata(RUNTIME));
            MetadataConverter.write(scope, RUNTIME, ffi, metadata);
            assertEquals(metadata, MetadataConverter.fromFfi(ffi));
        }
    }

    @Test
    void emptyActionStringsRoundTripThroughCrcAndCheckpoint() {
        var protocol = new Protocol(1, 2, Set.of(), Set.of());
        var metadata = metadata(Map.of("", ""));
        var transaction = new SetTransaction("", 9, Optional.empty());
        var domain = new DomainMetadata("", "", false);
        var crc = Crc.builder(7).withMetadata(metadata).withProtocol(protocol)
            .withFileStats(Crc.FileStatsState.indeterminate())
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.COMPLETE, List.of(transaction)))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.COMPLETE, List.of(domain)))
            .build();
        var checkpoint = new LastCheckpointHint(7, 0, OptionalLong.empty(),
            OptionalLong.empty(), OptionalLong.empty(), Optional.empty(), Optional.empty(),
            Optional.of(Map.of("", "")), Optional.of(new LastCheckpointV2(
                "checkpoint.json", OptionalLong.empty(), OptionalLong.empty(), Optional.empty(),
                Optional.of(List.of(CheckpointNonFileAction.transaction(transaction),
                    CheckpointNonFileAction.domainMetadata(domain))))));
        var expected = hint(protocol, metadata, Optional.of(checkpoint), Optional.of(crc));
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            var actual = SnapshotHintConverter.fromFfi(
                SnapshotHintConverter.toFfi(scope, RUNTIME, expected));
            assertEquals(List.of(transaction),
                actual.getCrc().orElseThrow().getSetTransactionState().getTransactions());
            assertEquals(List.of(domain),
                actual.getCrc().orElseThrow().getDomainMetadataState().getDomainMetadata());
            assertEquals(metadata, actual.getMetadata());
            var copiedCheckpoint = actual.getLastCheckpoint().orElseThrow();
            assertEquals(checkpoint.getTags(), copiedCheckpoint.getTags());
            var copiedActions = copiedCheckpoint.getV2Checkpoint().orElseThrow()
                .getNonFileActions().orElseThrow();
            try (FfiScope repackScope = FfiScope.confined(RUNTIME)) {
                var packed = LastCheckpointConverter.toFfi(repackScope, RUNTIME, copiedCheckpoint);
                var v2 = view(new FfiLastCheckpointV2(RUNTIME), packed.v2_checkpoint.get());
                int stride = Struct.size(new FfiCheckpointNonFileAction(RUNTIME));
                var txn = FfiConverterUtils.view(new FfiCheckpointNonFileAction(RUNTIME),
                    v2.non_file_actions.some.ptr.get(), 0, stride);
                var dm = FfiConverterUtils.view(new FfiCheckpointNonFileAction(RUNTIME),
                    v2.non_file_actions.some.ptr.get(), 1, stride);
                assertEquals(2, copiedActions.size());
                assertEquals(transaction,
                    CrcConverter.fromFfi(view(new FfiSetTransaction(RUNTIME), txn.payload.get())));
                assertEquals(domain,
                    CrcConverter.fromFfi(view(new FfiDomainMetadata(RUNTIME), dm.payload.get())));
            }
        }
    }

    @Test
    void crcUsesGeneratedStructsAndCanonicalActions() {
        Metadata metadata = metadata(Collections.emptyMap());
        Protocol protocol = new Protocol(1, 2, Set.of(), Set.of());
        Crc crc = Crc.builder(7L)
            .withMetadata(metadata)
            .withProtocol(protocol)
            .withFileStats(Crc.FileStatsState.complete(
                3L,
                111L,
                Optional.of(new Snapshot.FileSizeHistogram(
                    List.of(0L), List.of(3L), List.of(111L)))))
            .withInCommitTimestamp(OptionalLong.of(1234L))
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.COMPLETE,
                Collections.singletonList(
                    new SetTransaction("app", 9L, Optional.of(10L)))))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.PARTIAL, Collections.emptyList()))
            .withTransactionId(Optional.of("txn-id"))
            .withNumDeletedRecords(OptionalLong.of(5L))
            .withNumDeletionVectors(OptionalLong.of(2L))
            .withDeletedRecordCountsHistogram(Optional.of(
                new Crc.DeletedRecordCountsHistogram(new long[] {1L, 2L, 3L})))
            .build();
        SnapshotHint hint = hint(protocol, metadata, Optional.empty(), Optional.of(crc));

        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiSnapshotHint packed = SnapshotHintConverter.toFfi(scope, RUNTIME, hint);
            assertEquals(OptionalValueFfiSelectedCheckpointType_Tag.NoneFfiSelectedCheckpointType,
                packed.checkpoint_type.tag.get());
            FfiCrc packedCrc = view(new FfiCrc(RUNTIME), packed.crc.get());

            assertEquals(7L, packedCrc.version.get());
            assertEquals(3L, packedCrc.file_stats_state.file_stats.num_files.get());
            assertEquals(111L, packedCrc.file_stats_state.file_stats.table_size_bytes.get());
            assertEquals(1234L, packedCrc.in_commit_timestamp.some.get());
            assertEquals(1L, packedCrc.set_transaction_state.transactions.len.get());
            assertEquals(0L, packedCrc.domain_metadata_state.domain_metadata.len.get());
            assertNull(packedCrc.all_files.some.ptr.get());
            assertEquals(5L, packedCrc.num_deleted_records.some.get());
            assertEquals(2L, packedCrc.num_deletion_vectors.some.get());

            FfiDeletedRecordCountsHistogram histogram = view(
                new FfiDeletedRecordCountsHistogram(RUNTIME),
                packedCrc.deleted_record_counts_histogram.get());
            assertEquals(3L, histogram.deleted_record_counts.len.get());
            assertEquals(2L, histogram.deleted_record_counts.ptr.get().getLong(Long.BYTES));

            Crc copied = SnapshotHintConverter.fromFfi(packed).getCrc().orElseThrow();
            assertEquals(crc.getVersion(), copied.getVersion());
            assertEquals(crc.getTxnId(), copied.getTxnId());
            assertEquals(crc.getInCommitTimestamp(), copied.getInCommitTimestamp());
            assertEquals(crc.getSetTransactionState().getKind(),
                copied.getSetTransactionState().getKind());
            assertEquals(crc.getDomainMetadataState().getKind(),
                copied.getDomainMetadataState().getKind());
            assertEquals("app",
                copied.getSetTransactionState().getTransactions().get(0).appId());
            assertArrayEquals(new long[] {1, 2, 3}, copied.getDeletedRecordCountsHistogram()
                .orElseThrow().getDeletedRecordCounts());
        }
    }

    @Test
    void crcPreservesIndeterminateFileStats() {
        Metadata metadata = metadata(Collections.emptyMap());
        Protocol protocol = new Protocol(1, 2, Set.of(), Set.of());
        Crc crc = Crc.builder(7L)
            .withMetadata(metadata)
            .withProtocol(protocol)
            .withFileStats(Crc.FileStatsState.indeterminate())
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.PARTIAL, Collections.emptyList()))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.PARTIAL, Collections.emptyList()))
            .build();

        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiSnapshotHint packed = SnapshotHintConverter.toFfi(
                scope, RUNTIME, hint(protocol, metadata, Optional.empty(), Optional.of(crc)));
            assertEquals(OptionalValueFfiSelectedCheckpointType_Tag.NoneFfiSelectedCheckpointType,
                packed.checkpoint_type.tag.get());
            FfiCrc packedCrc = view(new FfiCrc(RUNTIME), packed.crc.get());

            assertEquals(
                FfiFileStatsStateKind.FfiFileStatsStateKindIndeterminate,
                packedCrc.file_stats_state.kind.get());
            assertEquals(0L, packedCrc.file_stats_state.file_stats.num_files.get());
            assertEquals(0L, packedCrc.file_stats_state.file_stats.table_size_bytes.get());
            assertNull(packedCrc.file_stats_state.file_size_histogram.get());
        }
    }

    @Test
    void generatedSnapshotHintLayoutsMatchNativeAbi() {
        assertEquals(24, Struct.size(new OptionalValueFfiStringArray(RUNTIME)));
        assertEquals(56, Struct.size(new FfiProtocol(RUNTIME)));
        assertEquals(160, Struct.size(new FfiMetadata(RUNTIME)));
        assertEquals(288, Struct.size(new FfiSnapshotHint(RUNTIME)));
        assertEquals(408, Struct.size(new FfiCrc(RUNTIME)));
        assertEquals(144, Struct.size(new FfiLastCheckpoint(RUNTIME)));
        assertEquals(96, Struct.size(new FfiLastCheckpointV2(RUNTIME)));
        assertEquals(16, Struct.size(new FfiCheckpointNonFileAction(RUNTIME)));
        assertEquals(40, Struct.size(new FfiDomainMetadata(RUNTIME)));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void publicationWatermarkPreservesAllThreeStates(int tag) {
        PublicationWatermark watermark = switch (tag) {
            case 0 -> PublicationWatermark.inferFromLogPaths();
            case 1 -> PublicationWatermark.noPublishedCommits();
            default -> PublicationWatermark.publishedThrough(5);
        };
        SnapshotHint hint = new SnapshotHint(
            7, SnapshotHintFreshness.LATEST, Collections.emptyList(),
            new Protocol(1, 2, Set.of(), Set.of()),
            metadata(Collections.emptyMap()), Optional.empty(), Optional.empty(), watermark);
        SnapshotHint copied;
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiSnapshotHint packed = SnapshotHintConverter.toFfi(scope, RUNTIME, hint);
            int expectedTag = switch (tag) {
                case 0 -> FfiPublicationWatermark_Tag.FfiPublicationWatermarkInferFromLogPaths;
                case 1 -> FfiPublicationWatermark_Tag.FfiPublicationWatermarkNoPublishedCommits;
                default -> FfiPublicationWatermark_Tag.FfiPublicationWatermarkPublishedThrough;
            };
            assertEquals(expectedTag, packed.publication_watermark.tag.get());
            if (watermark.getVersion().isPresent()) {
                assertEquals(watermark.getVersion().getAsLong(),
                    packed.publication_watermark.published_through.get());
            }
            copied = SnapshotHintConverter.fromFfi(packed);
        }
        assertEquals(watermark, copied.getPublicationWatermark());
        assertTrue(copied.getFreshness() == SnapshotHintFreshness.LATEST);
    }

    @Test
    void publicationWatermarkRejectsUnknownNativeTag() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiSnapshotHint packed = SnapshotHintConverter.toFfi(scope, RUNTIME,
                hint(new Protocol(1, 2, Set.of(), Set.of()), metadata(Collections.emptyMap()),
                    Optional.empty(), Optional.empty()));
            packed.publication_watermark.tag.set(99);
            assertThrows(IllegalArgumentException.class,
                () -> SnapshotHintConverter.fromFfi(packed));
        }
    }

    @Test
    void freshnessRejectsUnknownNativeTag() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiSnapshotHint packed = SnapshotHintConverter.toFfi(scope, RUNTIME,
                hint(new Protocol(1, 2, Set.of(), Set.of()), metadata(Collections.emptyMap()),
                    Optional.empty(), Optional.empty()));
            packed.freshness.set(99);
            assertThrows(IllegalArgumentException.class,
                () -> SnapshotHintConverter.fromFfi(packed));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void crcStatesRejectUnknownNativeTags(int state) {
        Crc crc = Crc.builder(7)
            .withMetadata(metadata(Collections.emptyMap()))
            .withProtocol(new Protocol(1, 2, Set.of(), Set.of()))
            .withFileStats(Crc.FileStatsState.indeterminate())
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.PARTIAL, Collections.emptyList()))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.PARTIAL, Collections.emptyList()))
            .build();
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiCrc packed = CrcConverter.toFfi(scope, RUNTIME, crc);
            switch (state) {
                case 0 -> packed.file_stats_state.kind.set(99);
                case 1 -> packed.set_transaction_state.kind.set(99);
                default -> packed.domain_metadata_state.kind.set(99);
            }
            assertThrows(IllegalArgumentException.class, () -> CrcConverter.fromFfi(packed));
        }
    }

    @Test
    void checkpointActionRejectsUnknownNativeTag() {
        LastCheckpointV2 v2 = new LastCheckpointV2(
            "00000000000000000007.checkpoint.test.parquet",
            OptionalLong.empty(), OptionalLong.empty(), Optional.empty(),
            Optional.of(Collections.singletonList(
                CheckpointNonFileAction.protocol(new Protocol(1, 2, Set.of(), Set.of())))));
        LastCheckpointHint checkpoint = new LastCheckpointHint(
            7, 1, OptionalLong.empty(), OptionalLong.empty(), OptionalLong.empty(),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(v2));
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiLastCheckpoint packed = LastCheckpointConverter.toFfi(
                scope, RUNTIME, checkpoint);
            FfiLastCheckpointV2 packedV2 = view(
                new FfiLastCheckpointV2(RUNTIME), packed.v2_checkpoint.get());
            FfiCheckpointNonFileAction action = view(
                new FfiCheckpointNonFileAction(RUNTIME), packedV2.non_file_actions.some.ptr.get());
            action.tag.set(99);
            assertThrows(IllegalArgumentException.class,
                () -> LastCheckpointConverter.fromFfi(packed));
        }
    }

    @Test
    void v2CheckpointUsesGeneratedTaggedUnionAndPreservesEmptyValues() {
        Metadata metadata = metadata(Collections.singletonMap("property", ""));
        Protocol protocol = new Protocol(3, 7, Collections.emptySet(), Collections.emptySet());
        SetTransaction transaction = new SetTransaction("app", 7L, Optional.empty());
        DomainMetadata domain = new DomainMetadata("domain", "", false);
        CheckpointMetadata checkpointMetadata =
            new CheckpointMetadata(7L, Optional.of(Collections.emptyMap()));
        LastCheckpointV2 v2 = new LastCheckpointV2(
            "00000000000000000007.checkpoint.test.parquet",
            OptionalLong.of(100L),
            OptionalLong.of(200L),
            Optional.of(Collections.singletonList(
                new Sidecar(
                    "_sidecars/part.parquet",
                    50L,
                    150L,
                    Optional.of(Collections.emptyMap())))),
            Optional.of(Arrays.asList(
                CheckpointNonFileAction.metadata(metadata),
                CheckpointNonFileAction.protocol(protocol),
                CheckpointNonFileAction.transaction(transaction),
                CheckpointNonFileAction.domainMetadata(domain),
                CheckpointNonFileAction.checkpointMetadata(checkpointMetadata))));
        LastCheckpointHint checkpoint = new LastCheckpointHint(
            7L,
            5L,
            OptionalLong.of(2),
            OptionalLong.of(100L),
            OptionalLong.empty(),
            Optional.of(""),
            Optional.of(""),
            Optional.of(Collections.emptyMap()),
            Optional.of(v2));

        LastCheckpointHint copied;
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiSnapshotHint packed = SnapshotHintConverter.toFfi(
                scope,
                RUNTIME,
                hint(protocol, metadata, Optional.of(checkpoint), Optional.empty()));
            FfiMetadata packedMetadata = packed.metadata;
            assertEmptyString(
                packedMetadata.configuration.ptr.get(),
                Struct.size(new KernelStringSlice(RUNTIME)));

            FfiLastCheckpoint packedCheckpoint =
                view(new FfiLastCheckpoint(RUNTIME), packed.last_checkpoint.get());
            assertEmptyString(packedCheckpoint.checkpoint_schema.some);
            assertEmptyString(packedCheckpoint.checksum.some);
            FfiLastCheckpointV2 packedV2 =
                view(new FfiLastCheckpointV2(RUNTIME), packedCheckpoint.v2_checkpoint.get());
            assertEquals(1L, packedV2.sidecar_files.some.len.get());
            assertEquals(5L, packedV2.non_file_actions.some.len.get());

            int stride = Struct.size(new FfiCheckpointNonFileAction(RUNTIME));
            int[] expectedTags = {
                FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionMetadata,
                FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionProtocol,
                FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionTransaction,
                FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionDomainMetadata,
                FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionCheckpointMetadata
            };
            Pointer actions = packedV2.non_file_actions.some.ptr.get();
            for (int index = 0; index < expectedTags.length; index++) {
                FfiCheckpointNonFileAction action = view(
                    new FfiCheckpointNonFileAction(RUNTIME),
                    actions.slice((long) index * stride, stride));
                assertEquals(expectedTags[index], action.tag.get());
                assertNotNull(action.payload.get());
            }

            FfiCheckpointNonFileAction transactionAction = view(
                new FfiCheckpointNonFileAction(RUNTIME),
                actions.slice(2L * stride, stride));
            FfiSetTransaction packedTransaction = view(
                new FfiSetTransaction(RUNTIME), transactionAction.payload.get());
            assertEquals("app", read(packedTransaction.app_id));
            assertEquals(7L, packedTransaction.version.get());
            assertEquals(1, packedTransaction.last_updated.tag.get());

            FfiCheckpointNonFileAction domainAction = view(
                new FfiCheckpointNonFileAction(RUNTIME),
                actions.slice(3L * stride, stride));
            FfiDomainMetadata packedDomain = view(
                new FfiDomainMetadata(RUNTIME), domainAction.payload.get());
            assertEquals("domain", read(packedDomain.domain));
            assertEquals("", read(packedDomain.configuration));
            assertEquals(0, packedDomain.removed.get());

            FfiCheckpointNonFileAction checkpointMetadataAction = view(
                new FfiCheckpointNonFileAction(RUNTIME),
                actions.slice(4L * stride, stride));
            FfiCheckpointMetadata packedCheckpointMetadata = view(
                new FfiCheckpointMetadata(RUNTIME), checkpointMetadataAction.payload.get());
            assertEquals(7L, packedCheckpointMetadata.version.get());
            assertEquals(0, packedCheckpointMetadata.tags.tag.get());
            assertNull(packedCheckpointMetadata.tags.some.ptr.get());
            assertEquals(0L, packedCheckpointMetadata.tags.some.len.get());
            copied = SnapshotHintConverter.fromFfi(packed).getLastCheckpoint().orElseThrow();
        }
        assertEquals(checkpoint.getCheckpointSchema(), copied.getCheckpointSchema());
        assertEquals(checkpoint.getParts(), copied.getParts());
        assertEquals(checkpoint.getChecksum(), copied.getChecksum());
        assertEquals(checkpoint.getTags(), copied.getTags());
        LastCheckpointV2 copiedV2 = copied.getV2Checkpoint().orElseThrow();
        assertEquals(v2.getPath(), copiedV2.getPath());
        assertEquals(v2.getSizeInBytes(), copiedV2.getSizeInBytes());
        assertEquals(v2.getModificationTime(), copiedV2.getModificationTime());
        Sidecar copiedSidecar = copiedV2.getSidecars().orElseThrow().get(0);
        assertEquals("_sidecars/part.parquet", copiedSidecar.getPath());
        assertEquals(Optional.of(Collections.emptyMap()), copiedSidecar.getTags());
        assertEquals(v2.getNonFileActions().orElseThrow().stream()
                .map(CheckpointNonFileAction::getKind).toList(),
            copiedV2.getNonFileActions().orElseThrow().stream()
                .map(CheckpointNonFileAction::getKind).toList());
    }

    @Test
    void v2CheckpointDistinguishesAbsentFromPresentEmptyCollections() {
        Metadata metadata = metadata(Collections.emptyMap());
        Protocol protocol = new Protocol(1, 2, Set.of(), Set.of());
        LastCheckpointV2 v2 = new LastCheckpointV2(
            "00000000000000000000.checkpoint.test.parquet",
            OptionalLong.empty(),
            OptionalLong.empty(),
            Optional.of(Collections.emptyList()),
            Optional.of(Collections.emptyList()));
        LastCheckpointHint checkpoint = new LastCheckpointHint(
            0L,
            0L,
            OptionalLong.empty(),
            OptionalLong.empty(),
            OptionalLong.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(v2));

        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiSnapshotHint packed = SnapshotHintConverter.toFfi(
                scope,
                RUNTIME,
                hint(protocol, metadata, Optional.of(checkpoint), Optional.empty()));
            FfiLastCheckpoint packedCheckpoint =
                view(new FfiLastCheckpoint(RUNTIME), packed.last_checkpoint.get());
            FfiLastCheckpointV2 packedV2 =
                view(new FfiLastCheckpointV2(RUNTIME), packedCheckpoint.v2_checkpoint.get());
            assertEquals(0, packedV2.sidecar_files.tag.get());
            assertNull(packedV2.sidecar_files.some.ptr.get());
            assertEquals(0L, packedV2.sidecar_files.some.len.get());
            assertEquals(0, packedV2.non_file_actions.tag.get());
            assertNull(packedV2.non_file_actions.some.ptr.get());
            assertEquals(0L, packedV2.non_file_actions.some.len.get());
        }
    }

    private static SnapshotHint hint(
            Protocol protocol,
            Metadata metadata,
            Optional<LastCheckpointHint> checkpoint,
            Optional<Crc> crc) {
        return new SnapshotHint(
            crc.map(Crc::getVersion).orElse(7L),
            SnapshotHintFreshness.LATEST,
            Collections.emptyList(),
            protocol,
            metadata,
            checkpoint,
            crc);
    }

    private static Metadata metadata(Map<String, String> configuration) {
        String schemaString = "{\"type\":\"struct\",\"fields\":[]}";
        return new Metadata(
            "table-id",
            Optional.of(""),
            Optional.of(""),
            "parquet", Collections.singletonMap("option", ""),
            schemaString,
            Collections.emptyList(),
            Optional.empty(),
            configuration);
    }

    private static void assertEmptyString(Pointer entry, long offset) {
        KernelStringSlice value = view(
            new KernelStringSlice(RUNTIME),
            entry.slice(offset, Struct.size(new KernelStringSlice(RUNTIME))));
        assertEmptyString(value);
    }

    private static void assertEmptyString(KernelStringSlice value) {
        assertNotNull(value.ptr.get());
        assertEquals(0L, value.len.get());
    }

    @ParameterizedTest
    @EnumSource(DeletionVectorDescriptor.StorageType.class)
    void crcAddRoundTripPreservesAllFields(DeletionVectorDescriptor.StorageType storage) {
        Add file = new Add("part.parquet", Map.of("date", "2026-10-14"),
            123, 456, true, Optional.of("{\"numRecords\":10}"),
            Optional.of(Map.of("missing", Optional.empty(), "tag", Optional.of("value"))),
            Optional.of(new DeletionVectorDescriptor(
                storage, "descriptor", Optional.of(7), 8, 9)),
            OptionalLong.of(10), OptionalLong.of(11), Optional.of("provider"));
        SnapshotHint expected = hint(Optional.of(List.of(file)));
        SnapshotHint copied;
        try (FfiScope scope = FfiScope.confined()) {
            copied = SnapshotHintConverter.fromFfi(
                SnapshotHintConverter.toFfi(scope, FfiRuntime.runtime(), expected));
        }
        assertEquals(expected.getCrc().orElseThrow().getAllFiles(),
            copied.getCrc().orElseThrow().getAllFiles());
        assertEquals(expected.getMetadata(), copied.getMetadata());
        assertEquals(expected.getLogFiles(), copied.getLogFiles());
        assertEquals(expected.getPublicationWatermark(), copied.getPublicationWatermark());
        assertEquals(expected.getProtocol(), copied.getProtocol());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesAbsentAndPresentEmptyAllFiles(boolean present) {
        var expected = present ? Optional.of(List.<Add>of()) : Optional.<List<Add>>empty();
        try (FfiScope scope = FfiScope.confined()) {
            var copied = SnapshotHintConverter.fromFfi(
                SnapshotHintConverter.toFfi(scope, FfiRuntime.runtime(), hint(expected)));
            assertEquals(expected, copied.getCrc().orElseThrow().getAllFiles());
        }
    }

    @Test
    void hintOwnsImmutableJavaValues() {
        var configuration = new LinkedHashMap<>(Map.of("property", "value"));
        Metadata metadata = new Metadata("id", Optional.empty(), Optional.empty(),
            "parquet", Map.of(), "schema JSON is retained verbatim",
            List.of(), Optional.empty(), configuration);
        var paths = new ArrayList<>(List.of(new FileMeta("memory:///log.json", 1, 2)));
        var hint = new SnapshotHint(0, SnapshotHintFreshness.LATEST, paths,
            new Snapshot.Protocol(1, 2, Set.of(), Set.of()),
            metadata, Optional.empty(), Optional.empty());
        paths.clear();
        configuration.clear();
        assertEquals(1, hint.getLogFiles().size());
        assertEquals("value", hint.getMetadata().configuration().get("property"));
        assertThrows(UnsupportedOperationException.class, () -> hint.getLogFiles().clear());
        assertThrows(UnsupportedOperationException.class,
            () -> hint.getMetadata().configuration().clear());
    }

    @ParameterizedTest
    @EnumSource(value = SnapshotHintFreshness.class, names = {"LATEST", "UNVERIFIED"})
    void freshnessRoundTrip(SnapshotHintFreshness freshness) {
        SnapshotHint original = hint(Optional.empty());
        var expected = new SnapshotHint(original.getVersion(), freshness, original.getLogFiles(),
            original.getProtocol(), original.getMetadata(), original.getLastCheckpoint(),
            original.getCrc(), original.getPublicationWatermark());
        try (FfiScope scope = FfiScope.confined()) {
            var ffi = SnapshotHintConverter.toFfi(scope, FfiRuntime.runtime(), expected);
            assertEquals(freshness.discriminant(), ffi.freshness.get());
            assertEquals(freshness, SnapshotHintConverter.fromFfi(ffi).getFreshness());
            ffi.freshness.set(99);
            assertThrows(IllegalArgumentException.class,
                () -> SnapshotHintConverter.fromFfi(ffi));
        }
    }

    @ParameterizedTest
    @EnumSource(value = SelectedCheckpointType.class, names = {"V1", "V2"})
    void checkpointTypeRoundTrip(SelectedCheckpointType type) {
        var expected = hint(Optional.empty()).withCheckpointType(Optional.of(type));
        try (FfiScope scope = FfiScope.confined()) {
            var ffi = SnapshotHintConverter.toFfi(scope, FfiRuntime.runtime(), expected);
            assertEquals(FfiConverterUtils.OPTIONAL_SOME, ffi.checkpoint_type.tag.get());
            assertEquals(type.discriminant(), ffi.checkpoint_type.some.get());
            assertEquals(Optional.of(type),
                SnapshotHintConverter.fromFfi(ffi).getCheckpointType());
        }
    }

    @Test
    void absentCheckpointTypeRoundTrip() {
        try (FfiScope scope = FfiScope.confined()) {
            var ffi = SnapshotHintConverter.toFfi(
                scope, FfiRuntime.runtime(), hint(Optional.empty()));
            assertEquals(FfiConverterUtils.OPTIONAL_NONE, ffi.checkpoint_type.tag.get());
            assertTrue(SnapshotHintConverter.fromFfi(ffi).getCheckpointType().isEmpty());
        }
    }

    @Test
    void invalidNativeCheckpointTypeTagIsRejected() {
        try (FfiScope scope = FfiScope.confined()) {
            var ffi = SnapshotHintConverter.toFfi(
                scope, FfiRuntime.runtime(), hint(Optional.empty()));
            ffi.checkpoint_type.tag.set(99);
            assertThrows(IllegalArgumentException.class,
                () -> SnapshotHintConverter.fromFfi(ffi));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 99})
    void invalidNativeCheckpointTypeIsRejected(int type) {
        try (FfiScope scope = FfiScope.confined()) {
            var ffi = SnapshotHintConverter.toFfi(
                scope, FfiRuntime.runtime(), hint(Optional.empty()));
            ffi.checkpoint_type.tag.set(FfiConverterUtils.OPTIONAL_SOME);
            ffi.checkpoint_type.some.set(type);
            assertThrows(IllegalArgumentException.class,
                () -> SnapshotHintConverter.fromFfi(ffi));
        }
    }

    @Test
    void unrecognizedCheckpointTypeIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> hint(Optional.empty())
            .withCheckpointType(Optional.of(SelectedCheckpointType.UNRECOGNIZED)));
    }

    @Test
    void unrecognizedFreshnessIsRejected() {
        SnapshotHint original = hint(Optional.empty());
        assertThrows(IllegalArgumentException.class, () -> new SnapshotHint(original.getVersion(),
            SnapshotHintFreshness.UNRECOGNIZED, original.getLogFiles(), original.getProtocol(),
            original.getMetadata(), original.getLastCheckpoint(), original.getCrc()));
    }

    @Test
    void nullPartitionValuesNormalizeBeforeTheFfiRoundTrip() {
        var partitions = new LinkedHashMap<String, String>();
        partitions.put("null", null);
        partitions.put("empty", "");
        var add = new Add("part.parquet", partitions, 1, 1, true, Optional.empty(),
            Optional.empty(), Optional.empty(), OptionalLong.empty(), OptionalLong.empty(),
            Optional.empty());
        try (FfiScope scope = FfiScope.confined()) {
            var ffi = SnapshotHintConverter.toFfi(
                scope, FfiRuntime.runtime(), hint(Optional.of(List.of(add))));
            var copied = SnapshotHintConverter.fromFfi(ffi)
                .getCrc().orElseThrow().getAllFiles().orElseThrow().get(0);
            assertEquals(Map.of("empty", ""), copied.partitionValues());
        }
    }

    private static SnapshotHint hint(Optional<List<Add>> files) {
        Metadata metadata = new Metadata("id", Optional.empty(), Optional.empty(),
            "parquet", Map.of(), "schema JSON is retained verbatim",
            List.of(), Optional.empty(), Map.of());
        var protocol = new Snapshot.Protocol(
            3, 7, Set.of("columnMapping"), Set.of("columnMapping"));
        var crc = Crc.builder(7).withMetadata(metadata).withProtocol(protocol)
            .withFileStats(Crc.FileStatsState.complete(1, 123, Optional.empty()))
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.COMPLETE, List.of()))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.PARTIAL, List.of()))
            .withAllFiles(files).build();
        return new SnapshotHint(7, SnapshotHintFreshness.LATEST,
            List.of(new FileMeta(
                "memory:///a%20b/_delta_log/00000000000000000007.json", 456, 123)),
            protocol, metadata, Optional.empty(), Optional.of(crc),
            PublicationWatermark.publishedThrough(6));
    }

    @Test
    void copiedMetadataDoesNotBorrowSourceStrings() {
        try (FfiScope source = FfiScope.confined(); FfiScope target = FfiScope.confined()) {
            FfiSnapshotHint hint = hint(source);
            string(source, hint.metadata.id, "source-id");
            string(source, hint.metadata.schema_string, "large schema kept separately");
            FfiSnapshotHint copy = SnapshotHintConverter.toFfi(
                target, FfiRuntime.runtime(), SnapshotHintConverter.fromFfi(hint));
            hint.metadata.id.ptr.get().putByte(0, (byte) 'X');
            source.close();
            assertEquals("source-id", read(copy.metadata.id));
            assertEquals("large schema kept separately", read(copy.metadata.schema_string));
        }
    }

    @Test
    void copiesCrcAddsNullableTagsAndDeletionVectors() {
        try (FfiScope source = FfiScope.confined(); FfiScope target = FfiScope.confined()) {
            FfiSnapshotHint hint = hint(source);
            FfiCrc crc = allocate(source, new FfiCrc(FfiRuntime.runtime()));
            hint.crc.set(Struct.getMemory(crc));
            metadata(source, crc.metadata);
            FfiAdd add = allocate(source, new FfiAdd(FfiRuntime.runtime()));
            string(source, add.path, "part.parquet");
            string(source, add.stats.some, "{\"numRecords\":10}");
            crc.all_files.some.ptr.set(Struct.getMemory(add));
            crc.all_files.some.len.set(1);
            FfiNullableStringMapEntry tag =
                allocate(source, new FfiNullableStringMapEntry(FfiRuntime.runtime()));
            string(source, tag.key, "nullable");
            tag.value.tag.set(1);
            add.tags.some.ptr.set(Struct.getMemory(tag));
            add.tags.some.len.set(1);
            FfiDeletionVectorDescriptor dv =
                allocate(source, new FfiDeletionVectorDescriptor(FfiRuntime.runtime()));
            string(source, dv.path_or_inline_dv, "inline-dv");
            dv.offset.some.set(7);
            dv.cardinality.set(3);
            add.deletion_vector.set(Struct.getMemory(dv));
            FfiSnapshotHint copy = SnapshotHintConverter.toFfi(
                target, FfiRuntime.runtime(), SnapshotHintConverter.fromFfi(hint));
            add.path.ptr.get().putByte(0, (byte) 'X');
            dv.path_or_inline_dv.ptr.get().putByte(0, (byte) 'X');
            source.close();
            FfiCrc copiedCrc = view(new FfiCrc(FfiRuntime.runtime()), copy.crc.get());
            FfiAdd copiedAdd = view(new FfiAdd(FfiRuntime.runtime()),
                copiedCrc.all_files.some.ptr.get());
            assertEquals("part.parquet", read(copiedAdd.path));
            assertEquals("{\"numRecords\":10}", read(copiedAdd.stats.some));
            FfiNullableStringMapEntry copiedTag = view(
                new FfiNullableStringMapEntry(FfiRuntime.runtime()), copiedAdd.tags.some.ptr.get());
            assertEquals("nullable", read(copiedTag.key));
            assertEquals(1, copiedTag.value.tag.get());
            FfiDeletionVectorDescriptor copiedDv = view(
                new FfiDeletionVectorDescriptor(FfiRuntime.runtime()),
                copiedAdd.deletion_vector.get());
            assertEquals("inline-dv", read(copiedDv.path_or_inline_dv));
            assertEquals(7, copiedDv.offset.some.get());
            assertEquals(3, copiedDv.cardinality.get());
        }
    }

    @Test
    void copiesV2CheckpointSidecarsAndActionPayloads() {
        try (FfiScope source = FfiScope.confined(); FfiScope target = FfiScope.confined()) {
            FfiSnapshotHint hint = hint(source);
            FfiLastCheckpoint checkpoint =
                allocate(source, new FfiLastCheckpoint(FfiRuntime.runtime()));
            FfiLastCheckpointV2 v2 =
                allocate(source, new FfiLastCheckpointV2(FfiRuntime.runtime()));
            FfiSidecar sidecar = allocate(source, new FfiSidecar(FfiRuntime.runtime()));
            string(source, v2.path, "checkpoint.parquet");
            string(source, sidecar.path, "sidecar.parquet");
            v2.sidecar_files.some.ptr.set(Struct.getMemory(sidecar));
            v2.sidecar_files.some.len.set(1);
            FfiCheckpointNonFileAction action =
                allocate(source, new FfiCheckpointNonFileAction(FfiRuntime.runtime()));
            FfiMetadata metadata = allocate(source, new FfiMetadata(FfiRuntime.runtime()));
            metadata(source, metadata);
            string(source, metadata.id, "checkpoint-metadata");
            string(source, metadata.schema_string, "checkpoint-schema");
            action.payload.set(Struct.getMemory(metadata));
            v2.non_file_actions.some.ptr.set(Struct.getMemory(action));
            v2.non_file_actions.some.len.set(1);
            checkpoint.v2_checkpoint.set(Struct.getMemory(v2));
            hint.last_checkpoint.set(Struct.getMemory(checkpoint));
            FfiSnapshotHint copy = SnapshotHintConverter.toFfi(
                target, FfiRuntime.runtime(), SnapshotHintConverter.fromFfi(hint));
            metadata.schema_string.ptr.get().putByte(0, (byte) 'X');
            sidecar.path.ptr.get().putByte(0, (byte) 'X');
            source.close();
            FfiLastCheckpoint copiedCheckpoint = view(
                new FfiLastCheckpoint(FfiRuntime.runtime()), copy.last_checkpoint.get());
            FfiLastCheckpointV2 copiedV2 = view(
                new FfiLastCheckpointV2(FfiRuntime.runtime()),
                copiedCheckpoint.v2_checkpoint.get());
            FfiSidecar copiedSidecar = view(
                new FfiSidecar(FfiRuntime.runtime()), copiedV2.sidecar_files.some.ptr.get());
            assertEquals("sidecar.parquet", read(copiedSidecar.path));
            FfiCheckpointNonFileAction copiedAction = view(
                new FfiCheckpointNonFileAction(FfiRuntime.runtime()),
                copiedV2.non_file_actions.some.ptr.get());
            FfiMetadata copiedMetadata = view(
                new FfiMetadata(FfiRuntime.runtime()), copiedAction.payload.get());
            assertEquals("checkpoint-metadata", read(copiedMetadata.id));
            assertEquals("checkpoint-schema", read(copiedMetadata.schema_string));
        }
    }

    private static FfiSnapshotHint hint(FfiScope scope) {
        FfiSnapshotHint hint = allocate(scope, new FfiSnapshotHint(FfiRuntime.runtime()));
        hint.checkpoint_type.tag.set(1);
        metadata(scope, hint.metadata);
        return hint;
    }

    private static void metadata(FfiScope scope, FfiMetadata value) {
        string(scope, value.id, "table-id");
        string(scope, value.format_provider, "parquet");
        string(scope, value.schema_string, "original-schema-json");
    }

    private static <T extends Struct> T allocate(FfiScope scope, T value) {
        return view(value, scope.alloc(Struct.size(value)).pointer());
    }

    private static <T extends Struct> T view(T value, Pointer memory) {
        value.useMemory(memory);
        return value;
    }

    private static void string(FfiScope scope, KernelStringSlice out, String value) {
        var bytes = scope.allocUtf8OrEmpty(value);
        out.ptr.set(bytes.pointer());
        out.len.set(bytes.size());
    }

    private static String read(KernelStringSlice value) {
        return FfiStrings.readUtf8(value.ptr.get(), value.len.get());
    }
}
