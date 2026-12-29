package delta.io.unified.internal;

import java.math.BigInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** Boundary checks for retained-state headroom without allocating enormous hints. */
class SnapshotHintMemoryEstimatorTest {
    @Test
    void cachedAddCapacityCoversGeometricGrowthIncludingIntBoundary() {
        int[] counts = {0, 1, 4, 5, 1023, 1024, 1025, 8192, 8193, Integer.MAX_VALUE};
        long[] capacities = {0, 4, 4, 8, 1024, 1024, 2048, 8192, 16384, 1L << 31};
        for (int i = 0; i < counts.length; i++) {
            assertEquals(capacities[i], SnapshotHintMemoryEstimator.cachedAddCapacity(counts[i]));
        }
    }

    @Test
    void mapCapacityIncludesLoadFactorAndSmallMapMinimum() {
        int[] counts = {0, 1, 3, 4, 7, 8, 14, 15, 28, 29, 896, 897, Integer.MAX_VALUE};
        long[] capacities = {0, 4, 4, 8, 8, 16, 16, 32, 32, 64, 1024, 2048, 1L << 32};
        for (int i = 0; i < counts.length; i++) {
            assertEquals(capacities[i], SnapshotHintMemoryEstimator.mapCapacity(counts[i]));
        }
    }

    @Test
    void nestedObjectsChargeOneLeafUntilTheFirstSplit() {
        assertEquals(0, SnapshotHintMemoryEstimator.metadataObjectFootprint(0));
        assertEquals(768, SnapshotHintMemoryEstimator.metadataObjectFootprint(1));
        assertEquals(768, SnapshotHintMemoryEstimator.metadataObjectFootprint(11));
        assertEquals(640 + 112 * 12, SnapshotHintMemoryEstimator.metadataObjectFootprint(12));
    }

    @Test
    void headroomRoundsUpWithoutIntermediateOverflow() {
        long largestBase = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TEN)
            .divide(BigInteger.valueOf(11)).longValueExact();
        for (long base : new long[] {4096, 4099, 4100, Long.MAX_VALUE / 100, largestBase}) {
            long expected = BigInteger.valueOf(base).multiply(BigInteger.valueOf(11))
                .add(BigInteger.valueOf(9)).divide(BigInteger.TEN).longValueExact();
            assertEquals(expected, SnapshotHintMemoryEstimator.retainedEstimate(base));
        }
        assertThrows(ArithmeticException.class,
            () -> SnapshotHintMemoryEstimator.retainedEstimate(largestBase + 1));
        assertThrows(ArithmeticException.class,
            () -> SnapshotHintMemoryEstimator.retainedEstimate(Long.MAX_VALUE));
    }
    @Test
    void negativeBucketSizesCannotReachAdmission() {
        // Given each invalid bucket independently.
        for (long[] buckets : new long[][] {{-1, 0, 0}, {0, -1, 0}, {0, 0, -1}}) {
            // When the sizing result is constructed, then negative bytes are rejected.
            assertThrows(IllegalArgumentException.class, () ->
                new SnapshotHintMemoryEstimator.Sizing(buckets[0], buckets[1], buckets[2], true));
        }
    }

}
