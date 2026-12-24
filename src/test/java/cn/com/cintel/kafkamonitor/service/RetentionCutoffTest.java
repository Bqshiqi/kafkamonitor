package cn.com.cintel.kafkamonitor.service;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：保留天数归一化、日界/滚动水位与固定时钟节流判定。 */
class RetentionCutoffTest {

    private static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");
    private static final Instant NOW = Instant.parse("2026-12-24T18:00:00Z"); // 本地 12-25 02:00
    private static final Clock FIXED = Clock.fixed(NOW, ZONE);

    @Test
    void normalizeDaysClampsNonPositiveToOne() {
        assertEquals(1, RetentionCutoff.normalizeDays(-10));
        assertEquals(1, RetentionCutoff.normalizeDays(0));
        assertEquals(1, RetentionCutoff.normalizeDays(1));
        assertEquals(30, RetentionCutoff.normalizeDays(30));
        assertEquals(180, RetentionCutoff.normalizeDays(180));
    }

    @Test
    void dayStartCutoffUsesInjectedClockZoneAndDayStart() {
        assertEquals(LocalDateTime.of(2026, 12, 25, 0, 0), RetentionCutoff.dayStartCutoff(FIXED));
        assertEquals(LocalDateTime.of(2026, 12, 24, 0, 0),
                RetentionCutoff.dayStartCutoff(Clock.fixed(NOW, ZoneId.of("UTC"))));
    }

    @Test
    void dayStartCutoffWithDaysMatchesInspectionAndConsumptionSemantics() {
        assertEquals(LocalDateTime.of(2026, 11, 25, 0, 0), RetentionCutoff.dayStartCutoff(FIXED, 30));
        assertEquals(LocalDateTime.of(2026, 12, 18, 0, 0), RetentionCutoff.dayStartCutoff(FIXED, 7));
        assertEquals(LocalDateTime.of(2026, 12, 24, 0, 0), RetentionCutoff.dayStartCutoff(FIXED, 0));
        assertEquals(LocalDateTime.of(2026, 12, 24, 0, 0), RetentionCutoff.dayStartCutoff(FIXED, -3));
    }

    @Test
    void rollingCutoffSupportsDaysAndFixedDuration() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 24, 11, 30, 15);
        assertEquals(LocalDateTime.of(2026, 6, 27, 11, 30, 15), RetentionCutoff.rollingCutoff(now, 180));
        assertEquals(LocalDateTime.of(2026, 12, 23, 11, 30, 15), RetentionCutoff.rollingCutoff(now, -1));
        assertEquals(now.minusHours(24), RetentionCutoff.rollingCutoff(now, Duration.ofHours(24)));
    }

    @Test
    void isDueThrottlesWithFixedClockAndExactBoundary() {
        long nowMs = FIXED.millis();
        long interval = 60 * 60 * 1000L;
        assertFalse(RetentionCutoff.isDue(FIXED, nowMs, interval));
        assertFalse(RetentionCutoff.isDue(FIXED, nowMs - interval + 1, interval));
        assertTrue(RetentionCutoff.isDue(FIXED, nowMs - interval, interval));
        assertTrue(RetentionCutoff.isDue(FIXED, 0L, interval));
    }
}
