package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.service.inspection.CronTriggerGate.Decision;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/** cron 边界纯状态机测试：首次启用、cron 变更、到达/错过/未到触发点、非法表达式边界。 */
class CronTriggerGateTest {

    private static final String CRON = "0 0 8 * * ?"; // 每天 08:00:00（Spring 6 字段：秒 分 时 日 月 周）
    private static final int POLL_SECONDS = 30;

    private final CronTriggerGate gate = new CronTriggerGate();

    @Test
    void firstEnableEstablishesBaselineWithoutTrigger() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 23, 8, 0);
        Decision d = gate.decide(CronState.empty(), CRON, now, POLL_SECONDS);

        assertFalse(d.shouldTrigger());
        assertEquals(now.minusSeconds(POLL_SECONDS), d.nextState().lastTrigger());
        assertEquals(CRON, d.nextState().lastCron());
    }

    @Test
    void nullStateTreatedAsEmpty() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 23, 8, 0);
        Decision d = gate.decide(null, CRON, now, POLL_SECONDS);

        assertFalse(d.shouldTrigger());
        assertEquals(now.minusSeconds(POLL_SECONDS), d.nextState().lastTrigger());
    }

    @Test
    void cronChangeResetsBaselineWithoutTrigger() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 23, 8, 0);
        CronState previous = new CronState(LocalDateTime.of(2026, 12, 22, 8, 0), "0 0 9 * * ?");

        Decision d = gate.decide(previous, CRON, now, POLL_SECONDS);

        assertFalse(d.shouldTrigger());
        assertEquals(now.minusSeconds(POLL_SECONDS), d.nextState().lastTrigger());
        assertEquals(CRON, d.nextState().lastCron());
    }

    @Test
    void triggerPointReachedAdvancesCursorToNow() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 23, 8, 0);
        CronState state = new CronState(now.minusSeconds(POLL_SECONDS), CRON);

        Decision d = gate.decide(state, CRON, now, POLL_SECONDS);

        assertTrue(d.shouldTrigger());
        assertEquals(now, d.nextState().lastTrigger());
        assertEquals(CRON, d.nextState().lastCron());
    }

    @Test
    void missedWindowsTriggerOnceAndCursorDiscardsRest() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 23, 10, 0);
        CronState state = new CronState(LocalDateTime.of(2026, 12, 20, 8, 0), CRON);

        Decision first = gate.decide(state, CRON, now, POLL_SECONDS);
        assertTrue(first.shouldTrigger());
        assertEquals(now, first.nextState().lastTrigger());

        Decision second = gate.decide(first.nextState(), CRON, now, POLL_SECONDS);
        assertFalse(second.shouldTrigger());
        assertEquals(now, second.nextState().lastTrigger());
    }

    @Test
    void beforeTriggerPointKeepsCursor() {
        LocalDateTime lastTrigger = LocalDateTime.of(2026, 12, 23, 7, 30);
        LocalDateTime now = LocalDateTime.of(2026, 12, 23, 7, 59);
        CronState state = new CronState(lastTrigger, CRON);

        Decision d = gate.decide(state, CRON, now, POLL_SECONDS);

        assertFalse(d.shouldTrigger());
        assertEquals(lastTrigger, d.nextState().lastTrigger());
        assertEquals(CRON, d.nextState().lastCron());
    }

    @Test
    void invalidCronPropagatesForServicePrecheck() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 23, 8, 0);
        String invalid = "not-a-cron";
        CronState state = new CronState(now.minusSeconds(POLL_SECONDS), invalid);

        assertThrows(IllegalArgumentException.class,
                () -> gate.decide(state, invalid, now, POLL_SECONDS));
    }
}
