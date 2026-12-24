package cn.com.cintel.kafkamonitor.service.consumption;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：poll 超时预算边界与等价时钟推导（ADR 0070）。 */
class PollBudgetTest {

    @Test
    void remainingSubtractsElapsedFromTimeout() {
        assertEquals(Duration.ofMillis(500), PollBudget.remaining(1000L, 1000L, 1500L));
        assertEquals(Duration.ofMillis(1000), PollBudget.remaining(1000L, 1000L, 1000L));
        assertEquals(Duration.ofMillis(250), PollBudget.remaining(1000L, 300L, 1050L));
    }

    @Test
    void remainingHitsZeroAndNegativeAtTimeoutBoundary() {
        assertEquals(Duration.ZERO, PollBudget.remaining(1000L, 1000L, 2000L));
        assertEquals(Duration.ofMillis(-1), PollBudget.remaining(1000L, 1000L, 2001L));
        assertTrue(PollBudget.remaining(1000L, 1000L, 2000L).isZero());
        assertTrue(PollBudget.remaining(1000L, 1000L, 2001L).isNegative());
    }

    @Test
    void remainingWithoutInjectedClockMatchesCurrentMillis() {
        long start = System.currentTimeMillis();
        Duration budget = PollBudget.remaining(start, 1000L);
        assertTrue(budget.toMillis() > 0 && budget.toMillis() <= 1000L);
    }
}
