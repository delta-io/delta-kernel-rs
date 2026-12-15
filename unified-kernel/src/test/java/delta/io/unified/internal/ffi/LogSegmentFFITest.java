package delta.io.unified.internal.ffi;

import delta.io.unified.FileMeta;
import delta.io.unified.LogSegment;
import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotTestUtils;
import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.bindings.FfiLogPath;
import delta.io.unified.internal.ffi.bindings.FfiLogSegment;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import jnr.ffi.Pointer;
import jnr.ffi.Struct;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Tag("native-only")
class LogSegmentFFITest {
    @Test
    void getterCopiesMetadataAndDoesNotRequireLiveEngine(@TempDir Path temp) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(temp);
        LogSegment segment;
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            engine.close();
            segment = snapshot.logSegment();
            assertEquals(1, segment.endVersion());
            assertEquals(2, segment.commitFiles().size());
            assertEquals(1, segment.maxPublishedVersion().orElseThrow());
            assertTrue(segment.checkpointVersion().isEmpty());
            assertTrue(segment.checkpointFiles().isEmpty());
            assertTrue(segment.latestCrcFile().orElseThrow().location()
                .endsWith("00000000000000000001.crc"));
            assertThrows(UnsupportedOperationException.class, () -> segment.commitFiles().clear());
            snapshot.close();
            assertThrows(IllegalStateException.class, snapshot::logSegment);
        }
        assertEquals(2, segment.commitFiles().size());
        assertTrue(segment.latestCommitFile().orElseThrow().size() > 0);
    }

    @Test
    void callbackFailureReturnsToJavaAndLeavesSnapshotUsable(@TempDir Path temp) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(temp);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            IllegalArgumentException failure = new IllegalArgumentException("conversion failed");
            Throwable caught = assertThrows(RuntimeException.class, () ->
                ((SnapshotImpl) snapshot).withHandle(pointer ->
                    LogSegmentFFI.read(pointer, value -> {
                        throw failure;
                    })));
            assertTrue(caught == failure || caught.getCause() == failure);
            assertEquals(1, snapshot.version());
            assertEquals(2, snapshot.logSegment().commitFiles().size());
        }
    }

    @Test
    void externalizedSnapshotRestoresForLogSegmentRead(@TempDir Path temp) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(temp);
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, table)) {
            LogSegment before = snapshot.logSegment();
            assertTrue(snapshot.externalize());
            assertEquals(before, snapshot.logSegment());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checkpointMetadataDecodesFromNative(boolean withTail, @TempDir Path temp)
            throws IOException {
        Path log = Files.createDirectories(temp.resolve("checkpointed/_delta_log"));
        String checkpoint = "00000000000000000001.checkpoint.parquet";
        String endCommit = withTail ? "00000000000000000002.json"
            : "00000000000000000001.json";
        List<String> names = new ArrayList<>(List.of(
            "00000000000000000000.json", "00000000000000000001.json",
            checkpoint, "_last_checkpoint"));
        if (withTail) names.add(endCommit);
        for (String name : names) {
            String resource = "/log_checkpoint/_delta_log/" + name;
            try (var input = getClass().getResourceAsStream(resource)) {
                assertNotNull(input, resource);
                Files.copy(input, log.resolve(name));
            }
        }
        FileMeta expectedCheckpoint = metadata(log.resolve(checkpoint));
        FileMeta expectedCommit = metadata(log.resolve(endCommit));
        LogSegment segment;
        try (Engine engine = Engine.defaultEngine(Map.of());
             Snapshot snapshot = Snapshot.load(engine, log.getParent().toUri().toString())) {
            segment = snapshot.logSegment();
        }
        assertEquals(withTail ? 2 : 1, segment.endVersion());
        assertEquals(OptionalLong.of(1), segment.checkpointVersion());
        assertEquals(List.of(expectedCheckpoint), segment.checkpointFiles());
        assertEquals(withTail ? List.of(expectedCommit) : List.of(), segment.commitFiles());
        assertEquals(Optional.of(expectedCommit), segment.latestCommitFile());
        assertTrue(segment.compactionFiles().isEmpty());
        assertTrue(segment.latestCrcFile().isEmpty());
        assertEquals(OptionalLong.of(withTail ? 2 : 1), segment.maxPublishedVersion());
        assertThrows(UnsupportedOperationException.class, () -> segment.checkpointFiles().clear());
    }

    @Test
    void decoderCopiesCompactionArrayAndKeepsSlicesDistinct() {
        String root = "file:///table%20name/_delta_log/";
        FileMeta commit = new FileMeta(root + "00000000000000000007.json", 107, 207);
        FileMeta checkpoint = new FileMeta(root + "00000000000000000001.checkpoint.parquet",
            101, 201);
        List<FileMeta> compactions = List.of(
            new FileMeta(root + "00000000000000000002.00000000000000000004.compacted.json",
                102, 202),
            new FileMeta(root + "00000000000000000005.00000000000000000006.compacted.json",
                105, 205));
        FileMeta crc = new FileMeta(root + "00000000000000000006.crc", 106, 206);
        LogSegment copied;
        try (FfiScope scope = FfiScope.confined()) {
            var runtime = FfiRuntime.runtime();
            FfiLogSegment record = FfiConverterUtils.allocate(scope, new FfiLogSegment(runtime));
            FfiConverterUtils.writeValueString(scope, record.log_root, root);
            record.end_version.set(7);
            FfiConverterUtils.writeOptionalUnsignedLong(record.checkpoint_version,
                OptionalLong.of(1));
            record.commit_files.ptr.set(LogPathConverter.pack(scope, runtime, List.of(commit)));
            record.commit_files.len.set(1);
            Pointer compactionRows = LogPathConverter.pack(scope, runtime, compactions);
            record.compaction_files.ptr.set(compactionRows);
            record.compaction_files.len.set(compactions.size());
            record.checkpoint_files.ptr.set(
                LogPathConverter.pack(scope, runtime, List.of(checkpoint)));
            record.checkpoint_files.len.set(1);
            record.latest_commit_file.set(record.commit_files.ptr.get());
            record.latest_crc_file.set(LogPathConverter.pack(scope, runtime, List.of(crc)));
            FfiConverterUtils.writeOptionalUnsignedLong(record.max_published_version,
                OptionalLong.of(7));

            copied = LogSegmentFFI.copy(record);
            // Overwrite borrowed descriptors while allocated to check that copies are independent.
            compactionRows.setMemory(0,
                compactions.size() * Struct.size(new FfiLogPath(runtime)), (byte) 0);
            Struct.getMemory(record).setMemory(0, Struct.size(record), (byte) 0);
        }
        assertEquals(new LogSegment(root, 7, OptionalLong.of(1), List.of(commit), compactions,
            List.of(checkpoint), Optional.of(commit), Optional.of(crc), OptionalLong.of(7)),
            copied);
        assertThrows(UnsupportedOperationException.class, () -> copied.compactionFiles().clear());
    }

    private static FileMeta metadata(Path path) throws IOException {
        return new FileMeta(path.toUri().toString(),
            Files.getLastModifiedTime(path).toMillis(), Files.size(path));
    }

    @Test
    void segmentLayoutMatchesNativeRecord() {
        FfiLogSegment segment = new FfiLogSegment(FfiRuntime.runtime());
        assertEquals(120, Struct.size(segment));
        assertEquals(0, segment.log_root.ptr.offset());
        assertEquals(8, segment.log_root.len.offset());
        assertEquals(16, segment.end_version.offset());
        assertEquals(24, segment.checkpoint_version.tag.offset());
        assertEquals(32, segment.checkpoint_version.some.offset());
        assertEquals(40, segment.commit_files.ptr.offset());
        assertEquals(48, segment.commit_files.len.offset());
        assertEquals(56, segment.compaction_files.ptr.offset());
        assertEquals(64, segment.compaction_files.len.offset());
        assertEquals(72, segment.checkpoint_files.ptr.offset());
        assertEquals(80, segment.checkpoint_files.len.offset());
        assertEquals(88, segment.latest_commit_file.offset());
        assertEquals(96, segment.latest_crc_file.offset());
        assertEquals(104, segment.max_published_version.tag.offset());
        assertEquals(112, segment.max_published_version.some.offset());
    }
}
