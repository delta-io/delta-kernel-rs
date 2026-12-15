package delta.io.unified.internal.ffi;

import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertThrows;

class MultithreadedExecutorConfigTest {
    @ParameterizedTest
    @CsvSource({"0,1", "-1,1", "1,0", "1,-1"})
    void specifiedLimitsMustBePositive(int workers, int blockingThreads) {
        assertThrows(IllegalArgumentException.class, () -> new MultithreadedExecutorConfig(
            OptionalInt.of(workers), OptionalInt.of(blockingThreads)));
    }

    @Test
    void limitsUseEmptyOptionalsInsteadOfNull() {
        assertThrows(NullPointerException.class,
            () -> new MultithreadedExecutorConfig(null, OptionalInt.empty()));
        assertThrows(NullPointerException.class,
            () -> new MultithreadedExecutorConfig(OptionalInt.empty(), null));
    }

    @Test
    void nullConfigDoesNotSelectTheBackgroundExecutor() {
        assertThrows(NullPointerException.class, () -> new DefaultEngineImpl(null));
    }
}
