package delta.io.unified.internal.ffi;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Tag;

@Tag("native-only")
class ResourceCleanupTest {

    @Test
    void closeSuppressingClosesResource() {
        AtomicBoolean closed = new AtomicBoolean(false);

        ResourceCleanup.closeSuppressing(() -> closed.set(true), new RuntimeException("primary"));

        assertTrue(closed.get());
    }

    @Test
    void closeSuppressingAttachesCleanupFailure() {
        RuntimeException primary = new RuntimeException("primary");
        RuntimeException cleanup = new RuntimeException("cleanup");

        ResourceCleanup.closeSuppressing(() -> { throw cleanup; }, primary);

        assertEquals(1, primary.getSuppressed().length);
        assertSame(cleanup, primary.getSuppressed()[0]);
    }

    @Test
    void closeSuppressingAcceptsNullResource() {
        assertDoesNotThrow(() ->
            ResourceCleanup.closeSuppressing(null, new RuntimeException("primary")));
    }

    @Test
    void closeSuppressingAvoidsSelfSuppression() {
        RuntimeException primary = new RuntimeException("primary");

        assertDoesNotThrow(() ->
            ResourceCleanup.closeSuppressing(() -> { throw primary; }, primary));

        assertEquals(0, primary.getSuppressed().length);
    }

    @Test
    void wrapOwnedClosesResourceOnConstructionFailure() {
        AtomicBoolean closed = new AtomicBoolean(false);
        RuntimeException primary = new RuntimeException("primary");

        RuntimeException thrown = assertThrows(
            RuntimeException.class,
            () -> ResourceCleanup.wrapOwned(
                () -> closed.set(true),
                () -> { throw primary; }));

        assertSame(primary, thrown);
        assertTrue(closed.get());
    }

    @Test
    void wrapOwnedTransfersResourceOnSuccess() {
        AtomicBoolean closed = new AtomicBoolean(false);
        Object wrapped = new Object();

        assertSame(wrapped, ResourceCleanup.wrapOwned(
            () -> closed.set(true), () -> wrapped));

        assertFalse(closed.get());
    }

    @Test
    void wrapOwnedPreservesErrorAndSuppressesCleanupFailure() {
        AssertionError primary = new AssertionError("primary");
        RuntimeException cleanup = new RuntimeException("cleanup");

        AssertionError thrown = assertThrows(AssertionError.class, () ->
            ResourceCleanup.wrapOwned(
                () -> { throw cleanup; },
                () -> { throw primary; }));

        assertSame(primary, thrown);
        assertEquals(1, thrown.getSuppressed().length);
        assertSame(cleanup, thrown.getSuppressed()[0]);
    }
}
