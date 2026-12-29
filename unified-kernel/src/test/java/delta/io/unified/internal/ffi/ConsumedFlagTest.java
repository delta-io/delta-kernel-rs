package delta.io.unified.internal.ffi;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Tag;

/** Tests {@link ConsumedFlag}. */
@Tag("native-only")
class ConsumedFlagTest {

    @Test
    void initiallyNotConsumed() {
        ConsumedFlag flag = new ConsumedFlag("Owner");
        assertFalse(flag.isConsumed());
        assertDoesNotThrow(() -> flag.requireNotConsumed("op"));
    }

    @Test
    void markConsumed_firstCallReturnsTrue() {
        ConsumedFlag flag = new ConsumedFlag("Owner");
        assertTrue(flag.markConsumed());
        assertTrue(flag.isConsumed());
    }

    @Test
    void markConsumed_secondCallReturnsFalse() {
        ConsumedFlag flag = new ConsumedFlag("Owner");
        flag.markConsumed();
        assertFalse(flag.markConsumed());
    }

    @Test
    void requireNotConsumed_afterFlipThrowsWithOwnerAndMethodInMessage() {
        ConsumedFlag flag = new ConsumedFlag("Widget");
        flag.markConsumed();
        IllegalStateException ex = assertThrows(
            IllegalStateException.class,
            () -> flag.requireNotConsumed("doStuff"));
        String msg = ex.getMessage();
        assertTrue(msg.contains("Widget"), "owner missing from message: " + msg);
        assertTrue(msg.contains("doStuff"), "method missing from message: " + msg);
    }

    @Test
    void concurrentMarkConsumed_flipsExactlyOnce() throws InterruptedException {
        int threads = 16;
        ConsumedFlag flag = new ConsumedFlag("Owner");
        AtomicInteger flips = new AtomicInteger(0);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        if (flag.markConsumed()) {
                            flips.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(done.await(5, TimeUnit.SECONDS),
                "threads did not finish within 5 seconds");
            assertEquals(1, flips.get(), "expected exactly one CAS winner");
            assertTrue(flag.isConsumed());
        } finally {
            pool.shutdownNow();
        }
    }
}
