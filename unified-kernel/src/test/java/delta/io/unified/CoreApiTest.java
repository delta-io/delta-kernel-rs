package delta.io.unified;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.RustKernelException;

class CoreApiTest {
    @TempDir Path directory;

    @ParameterizedTest
    @EnumSource(HistoryCommitType.class)
    void historyUsesInclusiveTimestampBoundariesAndPreservesFailures(HistoryCommitType type)
            throws Exception {
        String url = SnapshotTestUtils.createTwoVersionTable(directory);
        Path log = directory.resolve("table/_delta_log");
        Files.setLastModifiedTime(log.resolve("00000000000000000000.json"),
            FileTime.fromMillis(1000));
        Files.setLastModifiedTime(log.resolve("00000000000000000001.json"),
            FileTime.fromMillis(2000));
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, url)) {
            for (OptionalLong ratified : List.of(OptionalLong.empty(), OptionalLong.of(0))) {
                assertEquals(0, History.getEarliestCommit(
                    engine, log.toUri().toString(), ratified, type));
            }
            assertEquals(new CommitAt(0, 1000), snapshot.latestVersionAsOf(1000, type));
            assertEquals(new CommitAt(0, 1000), snapshot.firstVersionAfter(1000, type));
            assertEquals(new CommitAt(0, 1000), snapshot.latestVersionAsOf(1500, type));
            assertEquals(new CommitAt(1, 2000), snapshot.firstVersionAfter(1500, type));
            assertEquals(new CommitAt(1, 2000), snapshot.latestVersionAsOf(Long.MAX_VALUE, type));
            assertThrows(RustKernelException.class, () -> snapshot.latestVersionAsOf(999, type));
            assertThrows(RustKernelException.class, () -> snapshot.firstVersionAfter(2001, type));
            assertTrue(snapshot.externalize());
            assertEquals(new CommitAt(1, 2000), snapshot.firstVersionAfter(2000, type));
            snapshot.close();
            assertThrows(IllegalStateException.class, () -> snapshot.latestVersionAsOf(1500, type));
        }
    }

    @Test
    void builderPinsVersionsSeedsFromSnapshotsAndAcceptsHints() throws Exception {
        String url = SnapshotTestUtils.createTwoVersionTable(directory);
        try (Engine engine = Engine.defaultEngine(Map.of());
                SnapshotBuilder builder = SnapshotBuilder.forTable(engine, url)) {
            builder.atVersion(0).withIncrementalCrcReplay(IncrementalReplay.upToCommits(1));
            Snapshot seed = builder.build();
            assertEquals(0, seed.version());
            assertThrows(IllegalStateException.class, builder::build);
            try (seed; SnapshotBuilder next = SnapshotBuilder.fromSnapshot(engine, seed)) {
                seed.close();
                try (Snapshot snapshot = next.withIncrementalCrcReplay(
                        IncrementalReplay.unlimited()).build()) {
                    assertEquals(1, snapshot.version());
                    SnapshotHint hint = snapshot.toSnapshotHint();
                    try (SnapshotBuilder hinted = SnapshotBuilder.forTable(engine, url);
                            Snapshot copy = hinted.withSnapshotHint(hint).build()) {
                        assertEquals(1, copy.version());
                        assertEquals(snapshot.schema(), copy.schema());
                    }
                }
            }
            try (SnapshotBuilder capped = SnapshotBuilder.forTable(engine, url)) {
                capped.withMaxCatalogVersion(0).withLogTail(List.of());
                try (Snapshot snapshot = capped.build()) {
                    assertEquals(0, snapshot.version());
                }
                assertThrows(IllegalStateException.class, capped::build);
            }
        }
    }

    @Test
    void failedConsumingSetterInvalidatesBuilderAndCloseIsSafe() throws Exception {
        String url = SnapshotTestUtils.createTwoVersionTable(directory);
        try (Engine engine = Engine.defaultEngine(Map.of());
                SnapshotBuilder builder = SnapshotBuilder.forTable(engine, url)) {
            assertThrows(RustKernelException.class, () -> builder.withLogTail(List.of(
                new FileMeta(directory.resolve("not-a-log.txt").toUri().toString(), 0, 1))));
            assertThrows(IllegalStateException.class, builder::build);
        }
        try (Engine engine = Engine.defaultEngine(Map.of());
                SnapshotBuilder builder = SnapshotBuilder.forTable(engine, url)) {
            assertThrows(IllegalArgumentException.class, () -> builder.atVersion(-1));
            try (Snapshot snapshot = builder.build()) { assertEquals(1, snapshot.version()); }
        }
    }

    @Test
    void closedEngineRejectsErrorBearingBuilderOperationsBeforeNativeEntry() throws Exception {
        String url = SnapshotTestUtils.createTwoVersionTable(directory);
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot source = Snapshot.load(engine, url);
                SnapshotBuilder builder = SnapshotBuilder.forTable(engine, url)) {
            SnapshotHint hint = source.toSnapshotHint();
            source.close();
            engine.close();
            assertThrows(IllegalStateException.class, () -> builder.withLogTail(List.of()));
            assertThrows(IllegalStateException.class, () -> builder.withSnapshotHint(hint));
            assertThrows(IllegalStateException.class, builder::build);
        }
    }

    @Test
    void nativeCountersArePublicAndUnavailableBuildsReturnZero() {
        long current = NativeMemoryStats.currentBytes();
        long peak = NativeMemoryStats.peakBytes();
        assertTrue(current >= 0);
        assertTrue(peak >= current);
        long previousPeak = NativeMemoryStats.resetPeak();
        assertTrue(previousPeak >= peak);
        if (!NativeMemoryStats.trackingEnabled()) {
            assertEquals(0, current);
            assertEquals(0, peak);
            assertEquals(0, previousPeak);
        }
    }
}
