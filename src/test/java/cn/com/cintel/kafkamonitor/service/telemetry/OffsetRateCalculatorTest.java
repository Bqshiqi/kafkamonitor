package cn.com.cintel.kafkamonitor.service.telemetry;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** 纯单测：delta / normalizeRate 无外部依赖，语义与原 collector 一致。 */
class OffsetRateCalculatorTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 22, 10, 0, 0);

    @Test
    void deltaNormal() {
        assertEquals(50L, OffsetRateCalculator.delta(150L, 100L));
        assertEquals(0L, OffsetRateCalculator.delta(100L, 100L));
    }

    @Test
    void deltaRollbackReturnsZero() {
        assertEquals(0L, OffsetRateCalculator.delta(10L, 100L));
    }

    @Test
    void deltaFirstSampleReturnsZero() {
        assertEquals(0L, OffsetRateCalculator.delta(100L, -1L));
    }

    @Test
    void normalizeRateUsesActualInterval() {
        // 200 条 / 120 秒 → 100 条/分钟
        assertEquals(100.0, OffsetRateCalculator.normalizeRate(200L, T0, T0.plusSeconds(120)));
        // 30 条 / 30 秒 → 60 条/分钟
        assertEquals(60.0, OffsetRateCalculator.normalizeRate(30L, T0, T0.plusSeconds(30)));
    }

    @Test
    void normalizeRateNonPositiveIntervalFallsBackTo60Seconds() {
        assertEquals(100.0, OffsetRateCalculator.normalizeRate(100L, T0, T0));
        assertEquals(100.0, OffsetRateCalculator.normalizeRate(100L, T0, T0.minusSeconds(5)));
    }

    @Test
    void normalizeRateZeroOrNegativeDeltaIsZero() {
        assertEquals(0.0, OffsetRateCalculator.normalizeRate(0L, T0, T0.plusSeconds(30)));
        assertEquals(0.0, OffsetRateCalculator.normalizeRate(-5L, T0, T0.plusSeconds(30)));
    }
}
