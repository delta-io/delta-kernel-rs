package delta.io.unified;

import static org.junit.jupiter.api.Assertions.*;

import delta.io.unified.engine.Engine;
import delta.io.unified.exceptions.DeltaException;
import delta.io.unified.exceptions.KernelError;
import delta.io.unified.exceptions.RustKernelException;
import delta.io.unified.expressions.Expression;
import delta.io.unified.expressions.Predicate;
import delta.io.unified.expressions.Scalar;
import delta.io.unified.internal.ffi.EngineImpl;
import delta.io.unified.internal.ffi.FfiRuntime;
import delta.io.unified.internal.ffi.KernelErrors;
import delta.io.unified.internal.ffi.OwnedHandle;
import delta.io.unified.internal.ffi.ScanBuilderFFI;
import delta.io.unified.internal.ffi.SnapshotImpl;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveScanBuilder;
import delta.io.unified.internal.ffi.bindings.FfiStatsOptions_Tag;
import jnr.ffi.Pointer;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.StructVector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URISyntaxException;
import java.net.URL;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

class StatsOptionsTest {
    private static final List<String> PROFIT = List.of("cs_net_profit");

    private String tableUrl() throws URISyntaxException {
        String resource = "/workload-struct-stats/";
        URL table = getClass().getResource(resource);
        assertNotNull(table, "Missing test fixture " + resource);
        return table.toURI().toString();
    }

    @Test
    void factoriesMatchCoreRustOptions() {
        assertTrue(StatsOptions.jsonOnly().synthesizeJson());
        assertInstanceOf(StructStats.None.class, StatsOptions.jsonOnly().structStats());
        assertFalse(StatsOptions.none().synthesizeJson());
        assertInstanceOf(StructStats.None.class, StatsOptions.none().structStats());
        assertTrue(StatsOptions.all().synthesizeJson());
        assertEquals(new StructStats.AllIndexed(List.of()), StatsOptions.all().structStats());
        assertFalse(StatsOptions.allStruct().synthesizeJson());
        assertEquals(new StructStats.AllIndexed(List.of()), StatsOptions.allStruct().structStats());
        assertFalse(StatsOptions.structColumns(List.of(PROFIT)).synthesizeJson());
        assertEquals(new StructStats.Columns(List.of(PROFIT)),
            StatsOptions.structColumns(List.of(PROFIT)).structStats());
        assertFalse(StatsOptions.allStructWithExtraIndexed(List.of(PROFIT)).synthesizeJson());
        assertEquals(new StructStats.AllIndexed(List.of(PROFIT)),
            StatsOptions.allStructWithExtraIndexed(List.of(PROFIT)).structStats());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readsBeyond32FromStructOnlyCheckpointAndKeepsMissingStats(boolean extraIndexed)
            throws URISyntaxException {
        StatsOptions options = options(extraIndexed, List.of(PROFIT));
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl());
                ScanBuilder builder = snapshot.scanBuilder()) {
            Map<String, Long> values = stats(builder.withStats(options), PROFIT,
                expectedColumns(extraIndexed, 1));
            assertEquals(1L, values.get("low.parquet"));
            assertEquals(100L, values.get("high.parquet"));
            assertTrue(values.containsKey("unknown.parquet"));
            assertNull(values.get("unknown.parquet"));
            try (ScanBuilder filtered = snapshot.scanBuilder()) {
                Predicate predicate = new Predicate.Binary(Predicate.BinaryOp.GREATER_THAN,
                    new Expression.Column(PROFIT),
                    new Expression.Literal(new Scalar.LongValue(50)));
                assertEquals(Set.of("high.parquet", "unknown.parquet"),
                    stats(filtered.withStats(options).withPredicate(predicate), PROFIT,
                        expectedColumns(extraIndexed, 1)).keySet());
            }
            try (ScanBuilder control = snapshot.scanBuilder();
                    Scan scan = control.withStats(StatsOptions.allStruct()).build();
                    CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
                assertTrue(batches.hasNext());
                StructVector parsed = (StructVector) batches.next().data()
                    .getVector("stats_parsed");
                StructVector min = (StructVector) parsed.getChild("minValues");
                assertEquals(32, min.getChildrenFromFields().size());
                assertNull(min.getChild("cs_net_profit"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void pathsPreserveLiteralDotsAndNestedFieldsAndCopyMutableLists(boolean extraIndexed)
            throws URISyntaxException {
        List<String> path = new ArrayList<>(List.of("profit.with.dot"));
        List<List<String>> columns = new ArrayList<>(List.of(
            path, List.of("nested", "amount"), List.of("profit_\u03c0")));
        StatsOptions options = options(extraIndexed, columns);
        List<List<String>> copied = extraIndexed
            ? ((StructStats.AllIndexed) options.structStats()).extraIndexed()
            : ((StructStats.Columns) options.structStats()).requested();
        path.set(0, "missing");
        columns.clear();
        assertEquals(List.of(List.of("profit.with.dot"), List.of("nested", "amount"),
            List.of("profit_\u03c0")), copied);
        assertThrows(UnsupportedOperationException.class, () -> copied.clear());
        assertThrows(UnsupportedOperationException.class, () -> copied.get(0).clear());
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl());
                ScanBuilder builder = snapshot.scanBuilder()) {
            Map<String, Long> values = stats(builder.withStats(options),
                List.of("profit.with.dot"), expectedColumns(extraIndexed, 3));
            assertEquals(1L, values.get("low.parquet"));
            assertEquals(100L, values.get("high.parquet"));
            try (ScanBuilder unicode = snapshot.scanBuilder()) {
                assertEquals(values, stats(unicode.withStats(options), List.of("profit_\u03c0"),
                    expectedColumns(extraIndexed, 3)));
            }
            try (ScanBuilder nested = snapshot.scanBuilder()) {
                assertEquals(values, stats(nested.withStats(options), List.of("nested", "amount"),
                    expectedColumns(extraIndexed, 3)));
            }
        }
    }

    @Test
    void predefinedOptionsReplaceColumnSelections() throws URISyntaxException {
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl());
                ScanBuilder builder = snapshot.scanBuilder()) {
            builder.withStats(StatsOptions.structColumns(List.of(PROFIT)))
                .withStats(StatsOptions.allStruct());
            assertEquals(3, stats(builder, List.of("c0"), 32).size());
            try (ScanBuilder extra = snapshot.scanBuilder()) {
                extra.withStats(StatsOptions.none())
                    .withStats(StatsOptions.allStructWithExtraIndexed(List.of(PROFIT)));
                assertEquals(3, stats(extra, PROFIT, 33).size());
            }
        }
    }

    @Test
    void missingColumnsAndEmptySelectionsFollowKernelSemantics() throws URISyntaxException {
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl())) {
            for (List<String> path : List.of(List.of("missing"), List.<String>of())) {
                try (ScanBuilder builder = snapshot.scanBuilder()) {
                    assertDoesNotThrow(() -> builder.withStats(
                        StatsOptions.structColumns(List.of(path))));
                    if (path.isEmpty()) {
                        RustKernelException error =
                            assertThrows(RustKernelException.class, builder::build);
                        assertEquals(KernelError.GenericError, error.kind());
                        assertTrue(error.getMessage().contains("Column path cannot be empty"));
                    } else {
                        DeltaException error = assertThrows(DeltaException.class, builder::build);
                        assertEquals("DELTA_COLUMN_NOT_FOUND_IN_SCHEMA", error.condition());
                        assertEquals("42703", error.sqlState().orElseThrow());
                        assertEquals("missing", error.parameters().get("columnName"));
                    }
                    assertThrows(IllegalStateException.class,
                        () -> builder.withStats(StatsOptions.allStruct()));
                }
            }
            for (StatsOptions options : List.of(
                    StatsOptions.allStructWithExtraIndexed(List.of(List.of("missing"))),
                    StatsOptions.allStructWithExtraIndexed(List.of()))) {
                try (ScanBuilder builder = snapshot.scanBuilder()) {
                    assertEquals(3, stats(builder.withStats(options), List.of("c0"), 32).size());
                }
            }
            try (ScanBuilder builder = snapshot.scanBuilder();
                    Scan scan = builder.withStats(StatsOptions.all())
                        .withStats(StatsOptions.structColumns(List.of())).build();
                    CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
                assertTrue(batches.hasNext());
                var batch = batches.next();
                assertNull(batch.data().getVector("stats_parsed"));
                assertEquals(batch.data().getRowCount(),
                    batch.data().getVector("stats").getNullCount());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void invalidNativeSlicesConsumeBuilderAtAbiBoundary(boolean extraIndexed)
            throws URISyntaxException {
        try (Engine engine = Engine.defaultEngine(Map.of());
                Snapshot snapshot = Snapshot.load(engine, tableUrl());
                OwnedHandle<Pointer> builder = OwnedHandle.acquire(
                    ((SnapshotImpl) snapshot).withHandle(ScanBuilderFFI::createBuilder),
                    FfiRuntime.lib()::free_scan_builder, "test scan builder")) {
            EngineImpl engineImpl = (EngineImpl) engine;
            int tag = extraIndexed
                ? FfiStatsOptions_Tag.FfiStatsOptionsAllStructWithExtraIndexed
                : FfiStatsOptions_Tag.FfiStatsOptionsStructColumns;
            var result = new ExternResultHandleExclusiveScanBuilder(FfiRuntime.runtime());
            // Public options cannot express an invalid borrowed slice. Exercise the ABI directly.
            RustKernelException failure = assertThrows(RustKernelException.class,
                () -> engineImpl.withHandle(engineHandle -> {
                    builder.replace(pointer -> {
                        FfiRuntime.lib().kernel_scan_builder_with_stats(
                            pointer, engineHandle, tag, null, 1, result);
                        return result;
                    }, raw -> KernelErrors.unwrapEngineHandleResult("withStats", engineImpl, raw));
                    return null;
                }));
            assertEquals("withStats", failure.op());
            assertEquals(KernelError.GenericError, failure.kind());
            assertFalse(builder.ownsPointer());
            assertThrows(IllegalStateException.class, () -> builder.borrow(pointer -> pointer));
            assertDoesNotThrow(builder::close);
        }
    }

    private static StatsOptions options(boolean extraIndexed, List<List<String>> columns) {
        return extraIndexed ? StatsOptions.allStructWithExtraIndexed(columns)
            : StatsOptions.structColumns(columns);
    }

    private static int expectedColumns(boolean extraIndexed, int requested) {
        return (extraIndexed ? 32 : 0) + requested;
    }

    private Map<String, Long> stats(ScanBuilder builder, List<String> path, int expectedColumns) {
        Map<String, Long> result = new LinkedHashMap<>();
        try (Scan scan = builder.build();
                CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
            while (batches.hasNext()) {
                ScanMetadataBatch batch = batches.next();
                StructVector parsed = (StructVector) batch.data().getVector("stats_parsed");
                assertNotNull(parsed);
                assertEquals(batch.data().getRowCount(),
                    batch.data().getVector("stats").getNullCount());
                StructVector min = (StructVector) parsed.getChild("minValues");
                assertEquals(expectedColumns, min.getChildrenFromFields().size());
                FieldVector value = min;
                for (String segment : path) value = ((StructVector) value).getChild(segment);
                assertNotNull(value);
                boolean[] selected = batch.selection().orElse(null);
                for (int row = 0; row < batch.data().getRowCount(); row++) {
                    if (selected != null && !selected[row]) continue;
                    Object bound = value.getObject(row);
                    result.put(batch.data().getVector("path").getObject(row).toString(),
                        bound == null ? null : ((Number) bound).longValue());
                }
            }
        }
        return result;
    }
}
