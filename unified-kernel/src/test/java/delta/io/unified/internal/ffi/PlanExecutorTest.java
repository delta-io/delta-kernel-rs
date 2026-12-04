package delta.io.unified.internal.ffi;

import java.util.concurrent.atomic.AtomicInteger;

import delta.io.unified.engine.Engine;
import delta.io.unified.engine.PlanExecutor;
import delta.io.unified.engine.PlanExecutorCapabilities;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PlanExecutorTest {
    @Test
    void capabilitiesDefaultToFull() {
        assertEquals(PlanExecutorCapabilities.Full, new PlanExecutor() {}.capabilities());
    }

    @ParameterizedTest
    @EnumSource(value = PlanExecutorCapabilities.class, names = {"Full", "IoOnly"})
    void engineCapturesCapabilitiesOnce(PlanExecutorCapabilities capabilities) {
        AtomicInteger queries = new AtomicInteger();
        PlanExecutor executor = new PlanExecutor() {
            @Override
            public PlanExecutorCapabilities capabilities() {
                queries.incrementAndGet();
                return capabilities;
            }
        };
        try (Engine engine = Engine.planBasedEngine(executor)) {
            assertEquals(1, queries.get());
        }
        assertEquals(1, queries.get());
    }

    @Test
    void engineRejectsUnrecognizedCapabilities() {
        PlanExecutor executor = new PlanExecutor() {
            @Override
            public PlanExecutorCapabilities capabilities() {
                return PlanExecutorCapabilities.UNRECOGNIZED;
            }
        };
        assertThrows(IllegalArgumentException.class, () -> Engine.planBasedEngine(executor));
    }

    @Test
    void engineRejectsNullCapabilities() {
        PlanExecutor executor = new PlanExecutor() {
            @Override
            public PlanExecutorCapabilities capabilities() {
                return null;
            }
        };
        assertThrows(NullPointerException.class, () -> Engine.planBasedEngine(executor));
    }
}
