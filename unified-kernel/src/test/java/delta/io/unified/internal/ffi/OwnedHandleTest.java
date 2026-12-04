package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.lang.ref.WeakReference;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.Tag;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("native-only")
class OwnedHandleTest {

    @Test
    void ownsPointerTracksOwnershipTransitions() {
        OwnedHandle<Object> owned =
            OwnedHandle.acquire(new Object(), ignored -> {}, "owned handle");
        assertTrue(owned.ownsPointer());
        owned.close();

        OwnedHandle<Object> transferred =
            OwnedHandle.acquire(new Object(), ignored -> {}, "transferred handle");
        transferred.consume(value -> value);
        assertFalse(transferred.ownsPointer());
        transferred.close();

        Object replacement = new Object();
        OwnedHandle<Object> replaced =
            OwnedHandle.acquire(new Object(), ignored -> {}, "replaced handle");
        replaced.replace(ignored -> replacement);
        assertTrue(replaced.ownsPointer());
        assertSame(replacement, replaced.borrow(value -> value));
        replaced.close();

        OwnedHandle<Object> failedReplacement =
            OwnedHandle.acquire(new Object(), ignored -> {}, "failed replacement handle");
        assertThrows(IllegalStateException.class, () -> failedReplacement.replace(
            value -> value,
            ignored -> { throw new IllegalStateException("decoding failed"); }));
        assertFalse(failedReplacement.ownsPointer());
        failedReplacement.close();

        OwnedHandle<Object> closed =
            OwnedHandle.acquire(new Object(), ignored -> {}, "closed handle");
        closed.close();
        assertFalse(closed.ownsPointer());
    }

    @Test
    void registrationFailureLeavesOwnershipWithCallerAndAllowsRetry() {
        Object pointer = new Object();
        AtomicInteger frees = new AtomicInteger();
        AtomicInteger registrations = new AtomicInteger();
        OwnedHandle.CleanerRegistrar registrar = (owner, cleanup) -> {
            if (registrations.getAndIncrement() == 0) {
                throw new IllegalStateException("registration failed");
            }
            return () -> {};
        };

        assertThrows(IllegalStateException.class, () ->
            OwnedHandle.adoptForTest(
                pointer, ignored -> frees.incrementAndGet(), "test", registrar));
        assertEquals(0, frees.get());

        OwnedHandle<Object> handle = assertDoesNotThrow(() ->
            OwnedHandle.adoptForTest(
                pointer, ignored -> frees.incrementAndGet(), "test", registrar));
        handle.close();
        assertEquals(1, frees.get());
    }

    @Test
    void acquireValidatesArgumentsBeforeTakingOwnership() {
        Object pointer = new Object();
        AtomicInteger frees = new AtomicInteger();
        Consumer<Object> destructor = ignored -> frees.incrementAndGet();

        assertThrows(NullPointerException.class,
            () -> OwnedHandle.acquire(null, destructor, "test handle"));
        assertThrows(NullPointerException.class,
            () -> OwnedHandle.acquire(pointer, null, "test handle"));
        assertThrows(NullPointerException.class,
            () -> OwnedHandle.acquire(pointer, destructor, null));
        assertEquals(0, frees.get());
    }

    @Test
    void acquireRegistrationFailureReleasesOwnershipExactlyOnce() {
        Object pointer = new Object();
        AtomicInteger frees = new AtomicInteger();
        IllegalStateException registrationFailure =
            new IllegalStateException("registration failed");

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () ->
            OwnedHandle.acquireForTest(
                pointer,
                ignored -> frees.incrementAndGet(),
                "test handle",
                (owner, cleanup) -> { throw registrationFailure; }));

        assertSame(registrationFailure, thrown);
        assertEquals(1, frees.get());
    }

    @Test
    void acquireRegistrationErrorReleasesOwnershipExactlyOnce() {
        Object pointer = new Object();
        AtomicInteger frees = new AtomicInteger();
        AssertionError registrationFailure = new AssertionError("registration failed");

        AssertionError thrown = assertThrows(AssertionError.class, () ->
            OwnedHandle.acquireForTest(
                pointer,
                ignored -> frees.incrementAndGet(),
                "test handle",
                (owner, cleanup) -> { throw registrationFailure; }));

        assertSame(registrationFailure, thrown);
        assertEquals(1, frees.get());
    }

    @Test
    void acquireRegistrationAndCleanupFailuresAreBothPreserved() {
        Object pointer = new Object();
        IllegalStateException registrationFailure =
            new IllegalStateException("registration failed");
        IllegalStateException cleanupFailure = new IllegalStateException("cleanup failed");

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () ->
            OwnedHandle.acquireForTest(
                pointer,
                ignored -> { throw cleanupFailure; },
                "test handle",
                (owner, cleanup) -> { throw registrationFailure; }));

        assertSame(registrationFailure, thrown);
        assertEquals(1, thrown.getSuppressed().length);
        assertSame(cleanupFailure, thrown.getSuppressed()[0]);
    }


    @Test
    void consumeTransfersAfterOperationReturns() {
        AtomicInteger frees = new AtomicInteger();
        Object pointer = new Object();
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(pointer, ignored -> frees.incrementAndGet(), "test handle");

        assertSame(pointer, handle.consume(value -> value));
        handle.close();
        assertEquals(0, frees.get());
    }

    @Test
    void consumeVoidTransfersAfterOperationReturns() {
        AtomicInteger frees = new AtomicInteger();
        AtomicReference<Object> consumed = new AtomicReference<>();
        Object pointer = new Object();
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(pointer, ignored -> frees.incrementAndGet(), "test handle");

        handle.consumeVoid(consumed::set);
        handle.close();

        assertSame(pointer, consumed.get());
        assertEquals(0, frees.get());
    }

    @Test
    void consumeWithLeavesBothOwnedIfSecondHandleIsUnavailable() {
        AtomicInteger firstFrees = new AtomicInteger();
        AtomicInteger secondFrees = new AtomicInteger();
        OwnedHandle<Object> first = OwnedHandle.acquire(
            new Object(), ignored -> firstFrees.incrementAndGet(), "first");
        OwnedHandle<Object> second = OwnedHandle.acquire(
            new Object(), ignored -> secondFrees.incrementAndGet(), "second");
        second.close();

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> first.consumeWith(second, (left, right) -> null));
        assertTrue(failure.getMessage().contains("consume"));
        first.close();
        assertEquals(1, firstFrees.get());
        assertEquals(1, secondFrees.get());
    }

    @Test
    void consumeWithTransfersBothAfterOperationReturns() {
        AtomicInteger firstFrees = new AtomicInteger();
        AtomicInteger secondFrees = new AtomicInteger();
        Object firstPointer = new Object();
        Object secondPointer = new Object();
        OwnedHandle<Object> first = OwnedHandle.acquire(
            firstPointer, ignored -> firstFrees.incrementAndGet(), "first");
        OwnedHandle<Object> second = OwnedHandle.acquire(
            secondPointer, ignored -> secondFrees.incrementAndGet(), "second");

        first.consumeWith(second, (left, right) -> {
            assertSame(firstPointer, left);
            assertSame(secondPointer, right);
            return null;
        });
        first.close();
        second.close();
        assertEquals(0, firstFrees.get());
        assertEquals(0, secondFrees.get());
    }

    @Test
    void consumeWithOperationFailureReleasesBothBorrowsWithoutTransfer() {
        Object firstPointer = new Object();
        Object secondPointer = new Object();
        AtomicReference<Object> firstFreed = new AtomicReference<>();
        AtomicReference<Object> secondFreed = new AtomicReference<>();
        OwnedHandle<Object> first =
            OwnedHandle.acquire(firstPointer, firstFreed::set, "first");
        OwnedHandle<Object> second =
            OwnedHandle.acquire(secondPointer, secondFreed::set, "second");

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> first.consumeWith(second, (left, right) -> {
                throw new IllegalStateException("operation failed");
            }));

        assertEquals("operation failed", failure.getMessage());
        assertSame(firstPointer, first.borrow(value -> value));
        assertSame(secondPointer, second.borrow(value -> value));
        first.close();
        second.close();
        assertSame(firstPointer, firstFreed.get());
        assertSame(secondPointer, secondFreed.get());
    }

    @Test
    void withBorrowRunsOperationAgainstOwnedPointer() {
        Object pointer = new Object();
        try (OwnedHandle<Object> handle =
                OwnedHandle.acquire(pointer, ignored -> {}, "test handle")) {
            assertSame(pointer, handle.borrow(value -> value));
        }
    }

    @Test
    void borrowVoidRunsOperationAgainstOwnedPointer() {
        Object pointer = new Object();
        AtomicReference<Object> borrowed = new AtomicReference<>();
        try (OwnedHandle<Object> handle =
                OwnedHandle.acquire(pointer, ignored -> {}, "test handle")) {
            handle.borrowVoid(borrowed::set);
        }
        assertSame(pointer, borrowed.get());
    }

    @Test
    void closeInvokesDestructorExactlyOnce() {
        Object pointer = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        handle.close();
        handle.close();

        assertSame(pointer, freed.get());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
    }

    @Test
    void destructorFailureIsNotRetriedByCleaner() {
        AtomicInteger attempts = new AtomicInteger();
        OwnedHandle<Object> handle = OwnedHandle.acquire(new Object(), ignored -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("free failed");
        }, "test handle");

        assertThrows(IllegalStateException.class, handle::close);
        handle.close();

        assertEquals(1, attempts.get());
    }

    @Test
    void cleanerReleasesAbandonedHandlesAfterDestructorFailure() throws Exception {
        CountDownLatch failedCleanup = new CountDownLatch(1);
        WeakReference<OwnedHandle<Object>> failedHandle = abandonHandle(ignored -> {
            failedCleanup.countDown();
            throw new IllegalStateException("free failed");
        });
        awaitCleanup(failedHandle, failedCleanup);

        CountDownLatch successfulCleanup = new CountDownLatch(1);
        WeakReference<OwnedHandle<Object>> successfulHandle =
            abandonHandle(ignored -> successfulCleanup.countDown());
        awaitCleanup(successfulHandle, successfulCleanup);
    }

    @Test
    void cleanerDoesNotReleaseHandleDuringBorrow() throws Exception {
        CountDownLatch borrowStarted = new CountDownLatch(1);
        CountDownLatch releaseBorrow = new CountDownLatch(1);
        CountDownLatch cleanup = new CountDownLatch(1);
        AtomicReference<OwnedHandle<Object>> owner = new AtomicReference<>(
            OwnedHandle.acquire(new Object(), ignored -> cleanup.countDown(), "test handle"));
        WeakReference<OwnedHandle<Object>> weakOwner = new WeakReference<>(owner.get());

        Thread borrowThread = new Thread(() -> owner.get().borrow(value -> {
            borrowStarted.countDown();
            await(releaseBorrow);
            return null;
        }));
        borrowThread.start();
        assertTrue(borrowStarted.await(5, TimeUnit.SECONDS));
        owner.set(null);

        for (int i = 0; i < 20; i++) {
            System.gc();
            assertFalse(cleanup.await(25, TimeUnit.MILLISECONDS),
                "Cleaner ran while a borrow was active");
        }

        releaseBorrow.countDown();
        borrowThread.join();
        awaitCleanup(weakOwner, cleanup);
    }

    @Test
    void consumeFailureLeavesHandleOwned() {
        Object pointer = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> handle.consume(ignored -> {
                throw new IllegalStateException("failed before native entry");
            }));

        assertEquals("failed before native entry", failure.getMessage());
        assertSame(pointer, handle.borrow(value -> value));
        handle.close();
        assertSame(pointer, freed.get());
    }

    @Test
    void replacePublishesNewPointerWithoutFreeingConsumedPointer() {
        Object original = new Object();
        Object replacement = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, freed::set, "test handle");

        handle.replace(value -> {
            assertSame(original, value);
            return replacement;
        });

        assertSame(replacement, handle.borrow(value -> value));
        assertEquals(null, freed.get());
        handle.close();
        assertSame(replacement, freed.get());
    }

    @Test
    void replaceDowncallFailureLeavesOriginalPointerOwned() {
        Object original = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, freed::set, "test handle");

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> handle.replace(value -> {
                throw new IllegalStateException("failed before native entry");
            }));

        assertEquals("failed before native entry", failure.getMessage());
        assertSame(original, handle.borrow(value -> value));
        handle.close();
        assertSame(original, freed.get());
    }

    @Test
    void replaceDecodeFailureLeavesConsumedPointerTerminal() {
        Object original = new Object();
        Object rawResult = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, freed::set, "test handle");

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
            () -> handle.replace(value -> rawResult, raw -> {
                assertSame(rawResult, raw);
                throw new IllegalArgumentException("decode failed");
            }));

        assertEquals("decode failed", failure.getMessage());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
        handle.close();
        assertEquals(null, freed.get());
    }

    @Test
    void nullReplacementLeavesConsumedPointerTerminal() {
        Object original = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, freed::set, "test handle");

        NullPointerException failure = assertThrows(NullPointerException.class,
            () -> handle.replace(ignored -> null));

        assertEquals("replacement pointer", failure.getMessage());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
        handle.close();
        assertEquals(null, freed.get());
    }

    @Test
    void cleanerReleasesPublishedReplacement() throws Exception {
        Object original = new Object();
        Object replacement = new Object();
        CountDownLatch cleanup = new CountDownLatch(1);
        AtomicReference<Object> freed = new AtomicReference<>();
        WeakReference<OwnedHandle<Object>> weakOwner = abandonReplacedHandle(
            original, replacement, freed, cleanup);

        awaitCleanup(weakOwner, cleanup);

        assertSame(replacement, freed.get());
    }

    @Test
    void closeDuringReplaceDestroysOnlyReplacement() {
        Object original = new Object();
        Object replacement = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, freed::set, "test handle");

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> handle.replace(value -> {
                handle.close();
                assertEquals(null, freed.get());
                return replacement;
            }));

        assertTrue(failure.getMessage().contains("closed"));
        assertSame(replacement, freed.get());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
    }

    @Test
    void closeFromAnotherThreadDuringReplacementDecodeDestroysReplacement() throws Exception {
        Object original = new Object();
        Object replacement = new Object();
        CountDownLatch decodeStarted = new CountDownLatch(1);
        CountDownLatch releaseDecode = new CountDownLatch(1);
        CountDownLatch closeFinished = new CountDownLatch(1);
        AtomicReference<Object> freed = new AtomicReference<>();
        AtomicReference<Throwable> replaceFailure = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, freed::set, "test handle");

        Thread replaceThread = new Thread(() -> {
            try {
                handle.replace(value -> value, ignored -> {
                    decodeStarted.countDown();
                    await(releaseDecode);
                    return replacement;
                });
            } catch (Throwable failure) {
                replaceFailure.set(failure);
            }
        });
        Thread closeThread = new Thread(() -> {
            handle.close();
            closeFinished.countDown();
        });

        replaceThread.start();
        assertTrue(decodeStarted.await(5, TimeUnit.SECONDS));
        try {
            closeThread.start();
            assertTrue(closeFinished.await(5, TimeUnit.SECONDS));
            assertEquals(null, freed.get());
        } finally {
            releaseDecode.countDown();
            replaceThread.join();
            closeThread.join();
        }

        assertTrue(replaceFailure.get() instanceof IllegalStateException);
        assertSame(replacement, freed.get());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
    }

    @Test
    void consumeIsRejectedWhileReplacementIsInFlight() throws Exception {
        Object original = new Object();
        Object replacement = new Object();
        CountDownLatch replaceStarted = new CountDownLatch(1);
        CountDownLatch releaseReplace = new CountDownLatch(1);
        AtomicReference<Throwable> replaceFailure = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, ignored -> {}, "test handle");

        Thread replaceThread = new Thread(() -> {
            try {
                handle.replace(value -> {
                    replaceStarted.countDown();
                    await(releaseReplace);
                    return replacement;
                });
            } catch (Throwable failure) {
                replaceFailure.set(failure);
            }
        });
        replaceThread.start();
        assertTrue(replaceStarted.await(5, TimeUnit.SECONDS));
        try {
            assertThrows(IllegalStateException.class, () -> handle.consume(value -> value));
        } finally {
            releaseReplace.countDown();
            replaceThread.join();
        }

        assertEquals(null, replaceFailure.get());
        assertSame(replacement, handle.borrow(value -> value));
        handle.close();
    }

    @Test
    void successfulConsumeDisarmsCleanupAfterOperationReturns() {
        Object pointer = new Object();
        AtomicInteger frees = new AtomicInteger();
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(pointer, ignored -> frees.incrementAndGet(), "test handle");

        assertSame(pointer, handle.consume(value -> value));
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
        handle.close();
        assertEquals(0, frees.get());
    }

    @Test
    void closeDuringBorrowDefersCleanupUntilBorrowReturns() {
        Object pointer = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        handle.borrow(value -> {
            handle.close();
            assertEquals(null, freed.get());
            return null;
        });
        assertSame(pointer, freed.get());
    }

    @Test
    void consumeDuringDeferredCloseDisarmsCleanup() {
        AtomicInteger frees = new AtomicInteger();
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(new Object(), ignored -> frees.incrementAndGet(), "test handle");

        handle.consume(pointer -> {
            handle.close();
            return null;
        });

        assertEquals(0, frees.get());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
    }

    @Test
    void withBorrowPreservesOperationFailureWhenDeferredCleanupFails() {
        OwnedHandle<Object> handle = OwnedHandle.acquire(new Object(), ignored -> {
            throw new IllegalStateException("cleanup failed");
        }, "test handle");

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
            () -> handle.borrow(value -> {
                handle.close();
                throw new IllegalArgumentException("operation failed");
            }));

        assertEquals("operation failed", failure.getMessage());
        assertEquals(1, failure.getSuppressed().length);
        assertEquals("cleanup failed", failure.getSuppressed()[0].getMessage());
    }

    @Test
    void voidBorrowPreservesOperationFailureWhenDeferredCleanupFails() {
        OwnedHandle<Object> handle = OwnedHandle.acquire(new Object(), ignored -> {
            throw new IllegalStateException("cleanup failed");
        }, "test handle");

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
            () -> handle.borrow(value -> {
                handle.close();
                throw new IllegalArgumentException("operation failed");
            }));

        assertEquals("operation failed", failure.getMessage());
        assertEquals(1, failure.getSuppressed().length);
        assertEquals("cleanup failed", failure.getSuppressed()[0].getMessage());
    }

    @Test
    void reentrantTransferDuringBorrowIsRejected() {
        Object pointer = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        handle.borrow(value -> {
            assertThrows(IllegalStateException.class,
                () -> handle.consume(transferred -> transferred));
            assertEquals(null, freed.get());
            return null;
        });
        handle.close();
        assertSame(pointer, freed.get());
    }

    @Test
    void closeDuringSuccessfulTransferDoesNotFreeTransferredHandle() {
        Object pointer = new Object();
        AtomicInteger frees = new AtomicInteger();
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(pointer, ignored -> frees.incrementAndGet(), "test handle");

        assertSame(pointer, handle.consume(value -> {
            handle.close();
            return value;
        }));
        handle.close();
        assertEquals(0, frees.get());
    }

    @Test
    void closeDuringFailedConsumeFreesOwnedHandleAfterBorrowReturns() {
        Object pointer = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> handle.consume(value -> {
                handle.close();
                assertEquals(null, freed.get());
                throw new IllegalStateException("transfer failed");
            }));

        assertEquals("transfer failed", failure.getMessage());
        assertSame(pointer, freed.get());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
    }

    @Test
    void concurrentBorrowsRunAtTheSameTime() throws Exception {
        CountDownLatch borrowsStarted = new CountDownLatch(2);
        CountDownLatch releaseBorrows = new CountDownLatch(1);
        AtomicInteger activeBorrows = new AtomicInteger();
        AtomicInteger maxActiveBorrows = new AtomicInteger();
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(new Object(), ignored -> {}, "test handle");

        Runnable borrow = () -> handle.borrow(value -> {
            int active = activeBorrows.incrementAndGet();
            maxActiveBorrows.accumulateAndGet(active, Math::max);
            borrowsStarted.countDown();
            await(releaseBorrows);
            activeBorrows.decrementAndGet();
            return null;
        });
        Thread first = new Thread(borrow);
        Thread second = new Thread(borrow);
        first.start();
        second.start();
        try {
            assertTrue(borrowsStarted.await(5, TimeUnit.SECONDS));
        } finally {
            releaseBorrows.countDown();
            first.join();
            second.join();
            handle.close();
        }

        assertEquals(2, maxActiveBorrows.get());
    }

    @Test
    void closeReturnsWhileBorrowIsInFlightAndLastBorrowCleansUp() throws Exception {
        Object pointer = new Object();
        CountDownLatch borrowStarted = new CountDownLatch(1);
        CountDownLatch releaseBorrow = new CountDownLatch(1);
        CountDownLatch closeFinished = new CountDownLatch(1);
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        Thread borrowThread = new Thread(() -> handle.borrow(value -> {
            borrowStarted.countDown();
            await(releaseBorrow);
            assertSame(pointer, value);
            return null;
        }));
        Thread closeThread = new Thread(() -> {
            handle.close();
            closeFinished.countDown();
        });
        borrowThread.start();
        assertTrue(borrowStarted.await(5, TimeUnit.SECONDS));
        closeThread.start();

        assertTrue(closeFinished.await(5, TimeUnit.SECONDS));
        assertEquals(null, freed.get());
        assertThrows(IllegalStateException.class, () -> handle.borrow(value -> value));
        releaseBorrow.countDown();
        borrowThread.join();
        closeThread.join();

        assertSame(pointer, freed.get());
        assertEquals(0, closeFinished.getCount());
    }

    @Test
    void transferIsRejectedWhileBorrowIsInFlight() throws Exception {
        CountDownLatch borrowStarted = new CountDownLatch(1);
        CountDownLatch releaseBorrow = new CountDownLatch(1);
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(new Object(), ignored -> {}, "test handle");

        Thread borrowThread = new Thread(() -> handle.borrow(value -> {
            borrowStarted.countDown();
            await(releaseBorrow);
            return null;
        }));
        borrowThread.start();
        assertTrue(borrowStarted.await(5, TimeUnit.SECONDS));
        try {
            assertThrows(IllegalStateException.class,
                () -> handle.consume(value -> value));
        } finally {
            releaseBorrow.countDown();
            borrowThread.join();
            handle.close();
        }
    }

    @Test
    void exclusiveBorrowRejectsConcurrentBorrow() throws Exception {
        CountDownLatch exclusiveBorrowStarted = new CountDownLatch(1);
        CountDownLatch releaseExclusiveBorrow = new CountDownLatch(1);
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(new Object(), ignored -> {}, "test handle");

        Thread borrowThread = new Thread(() -> handle.consume(value -> {
            exclusiveBorrowStarted.countDown();
            await(releaseExclusiveBorrow);
            return null;
        }));
        borrowThread.start();
        assertTrue(exclusiveBorrowStarted.await(5, TimeUnit.SECONDS));
        try {
            assertThrows(IllegalStateException.class,
                () -> handle.borrow(value -> value));
        } finally {
            releaseExclusiveBorrow.countDown();
            borrowThread.join();
            handle.close();
        }
    }

    @Test
    void exclusiveBorrowDoesNotTransferOwnership() {
        Object pointer = new Object();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        assertSame(pointer, handle.borrowExclusive(value -> value));
        assertSame(pointer, handle.borrow(value -> value));
        handle.close();
        assertSame(pointer, freed.get());
    }

    @Test
    void exclusiveBorrowVoidDoesNotTransferOwnership() {
        Object pointer = new Object();
        AtomicReference<Object> borrowed = new AtomicReference<>();
        AtomicReference<Object> freed = new AtomicReference<>();
        OwnedHandle<Object> handle = OwnedHandle.acquire(pointer, freed::set, "test handle");

        handle.borrowExclusiveVoid(borrowed::set);
        assertSame(pointer, handle.borrow(value -> value));
        handle.close();

        assertSame(pointer, borrowed.get());
        assertSame(pointer, freed.get());
    }

    @Test
    void exclusiveBorrowRejectsConcurrentExclusiveBorrow() throws Exception {
        CountDownLatch exclusiveBorrowStarted = new CountDownLatch(1);
        CountDownLatch releaseExclusiveBorrow = new CountDownLatch(1);
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(new Object(), ignored -> {}, "test handle");

        Thread borrowThread = new Thread(() -> handle.borrowExclusive(value -> {
            exclusiveBorrowStarted.countDown();
            await(releaseExclusiveBorrow);
            return null;
        }));
        borrowThread.start();
        assertTrue(exclusiveBorrowStarted.await(5, TimeUnit.SECONDS));
        try {
            assertThrows(IllegalStateException.class,
                () -> handle.borrowExclusive(value -> value));
        } finally {
            releaseExclusiveBorrow.countDown();
            borrowThread.join();
            handle.close();
        }
    }

    @Test
    void crossedExclusiveOperationsFailInsteadOfDeadlocking() throws Exception {
        OwnedHandle<Object> first =
            OwnedHandle.acquire(new Object(), ignored -> {}, "first handle");
        OwnedHandle<Object> second =
            OwnedHandle.acquire(new Object(), ignored -> {}, "second handle");
        CountDownLatch borrowsStarted = new CountDownLatch(2);
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        AtomicReference<Throwable> secondFailure = new AtomicReference<>();

        Thread firstThread = new Thread(() -> {
            try {
                first.borrowExclusive(pointer -> {
                    borrowsStarted.countDown();
                    await(borrowsStarted);
                    assertThrows(IllegalStateException.class,
                        () -> second.consumeWith(first, (left, right) -> null));
                    return null;
                });
            } catch (Throwable failure) {
                firstFailure.set(failure);
            }
        });
        Thread secondThread = new Thread(() -> {
            try {
                second.borrowExclusive(pointer -> {
                    borrowsStarted.countDown();
                    await(borrowsStarted);
                    assertThrows(IllegalStateException.class,
                        () -> first.consumeWith(second, (left, right) -> null));
                    return null;
                });
            } catch (Throwable failure) {
                secondFailure.set(failure);
            }
        });
        firstThread.setDaemon(true);
        secondThread.setDaemon(true);

        firstThread.start();
        secondThread.start();
        firstThread.join(5_000);
        secondThread.join(5_000);

        assertFalse(firstThread.isAlive(), "first crossed operation deadlocked");
        assertFalse(secondThread.isAlive(), "second crossed operation deadlocked");
        assertEquals(null, firstFailure.get());
        assertEquals(null, secondFailure.get());
        first.close();
        second.close();
    }

    private static WeakReference<OwnedHandle<Object>> abandonHandle(
            Consumer<Object> destructor) {
        OwnedHandle<Object> handle =
            OwnedHandle.acquire(new Object(), destructor, "abandoned test handle");
        return new WeakReference<>(handle);
    }

    private static OwnedHandle<Pointer> testPointerHandle(AtomicInteger frees) {
        Pointer pointer = Pointer.wrap(Runtime.getSystemRuntime(), 1L);
        return OwnedHandle.acquire(
            pointer, ignored -> frees.incrementAndGet(), "test pointer handle");
    }

    private static WeakReference<OwnedHandle<Object>> abandonReplacedHandle(
            Object original,
            Object replacement,
            AtomicReference<Object> freed,
            CountDownLatch cleanup) {
        OwnedHandle<Object> handle = OwnedHandle.acquire(original, pointer -> {
            freed.set(pointer);
            cleanup.countDown();
        }, "abandoned replacement test handle");
        handle.replace(ignored -> replacement);
        return new WeakReference<>(handle);
    }

    private static void awaitCleanup(
            WeakReference<OwnedHandle<Object>> handle, CountDownLatch cleanup) throws Exception {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (cleanup.getCount() != 0 && System.nanoTime() < deadlineNanos) {
            System.gc();
            cleanup.await(50, TimeUnit.MILLISECONDS);
        }
        assertTrue(handle.get() == null, "OwnedHandle was not garbage collected");
        assertEquals(0, cleanup.getCount(), "Cleaner did not invoke the destructor");
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
