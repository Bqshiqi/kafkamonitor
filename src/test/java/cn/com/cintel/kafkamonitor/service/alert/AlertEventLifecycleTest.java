package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：resolve 判定、静默时钟、静默时长上限与 7 天保留边界（注入固定 Clock/now）。 */
class AlertEventLifecycleTest {

    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 23, 10, 0);
    private static final Clock FIXED_CLOCK = Clock.fixed(NOW.toInstant(ZoneOffset.UTC), ZoneOffset.UTC);

    @Test
    void statusConstantsMatchContract() {
        assertEquals("FIRING", AlertEventLifecycle.FIRING);
        assertEquals("RESOLVED", AlertEventLifecycle.RESOLVED);
        assertEquals("FIRING", new AlertEvent().getStatus());
        assertEquals(7, AlertEventLifecycle.RESOLVED_RETENTION_DAYS);
        assertEquals(7L * 24 * 60, AlertEventLifecycle.MAX_SILENCE_MINUTES);
    }

    @Test
    void resolveSetsStatusAndResolvedAtFromNow() {
        AlertEvent event = AlertEvent.builder().status(AlertEventLifecycle.FIRING).build();
        LocalDateTime now = LocalDateTime.now(FIXED_CLOCK);
        AlertEventLifecycle.resolve(event, now);
        assertEquals(AlertEventLifecycle.RESOLVED, event.getStatus());
        assertEquals(now, event.getResolvedAt());

        LocalDateTime later = now.plusMinutes(5);
        AlertEventLifecycle.resolve(event, later);
        assertEquals(AlertEventLifecycle.RESOLVED, event.getStatus());
        assertEquals(later, event.getResolvedAt());
    }

    @Test
    void silenceWindowUsesStrictAfterNow() {
        assertFalse(AlertEventLifecycle.isSilenced(null, NOW));
        assertTrue(AlertEventLifecycle.isSilenced(NOW.plusSeconds(1), NOW));
        assertFalse(AlertEventLifecycle.isSilenced(NOW, NOW));
        assertFalse(AlertEventLifecycle.isSilenced(NOW.minusSeconds(1), NOW));
    }

    @Test
    void silenceMinutesAndUntilRespectSevenDayCap() {
        assertFalse(AlertEventLifecycle.isValidSilenceMinutes(0));
        assertFalse(AlertEventLifecycle.isValidSilenceMinutes(-1));
        assertTrue(AlertEventLifecycle.isValidSilenceMinutes(1));
        assertTrue(AlertEventLifecycle.isValidSilenceMinutes(AlertEventLifecycle.MAX_SILENCE_MINUTES));
        assertFalse(AlertEventLifecycle.isValidSilenceMinutes(AlertEventLifecycle.MAX_SILENCE_MINUTES + 1));

        LocalDateTime now = LocalDateTime.now(FIXED_CLOCK);
        assertEquals(now.plusMinutes(60), AlertEventLifecycle.silenceUntil(now, 60));
        assertEquals(now.plusDays(7),
                AlertEventLifecycle.silenceUntil(now, AlertEventLifecycle.MAX_SILENCE_MINUTES));
        assertEquals(Instant.parse("2026-12-23T10:00:00Z"), FIXED_CLOCK.instant());
    }

    @Test
    void retentionCutoffIsExactlySevenDaysBeforeNow() {
        assertEquals(NOW.minusDays(7), AlertEventLifecycle.retentionCutoff(NOW));
        assertEquals(NOW.minusDays(7).minusSeconds(1).isBefore(AlertEventLifecycle.retentionCutoff(NOW)), true);
        assertEquals(NOW.minusDays(7).plusSeconds(1).isBefore(AlertEventLifecycle.retentionCutoff(NOW)), false);
        assertEquals(NOW.minusDays(7), LocalDateTime.now(FIXED_CLOCK).minusDays(7));
    }
}
