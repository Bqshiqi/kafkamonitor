package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.security.LoginPolicy.Outcome;
import cn.com.cintel.kafkamonitor.security.LoginPolicy.State;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：固定 now，不启动 Spring / DB，不依赖系统时钟。 */
class LoginPolicyTest {

    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 24, 10, 0, 0);

    @Test
    void fifthFailureLocksForFifteenMinutesAndResetsCounter() {
        assertInstanceOf(Outcome.Failed.class,
                LoginPolicy.evaluate(new State(3, null, true), () -> false, NOW));

        Outcome outcome = LoginPolicy.evaluate(new State(4, null, true), () -> false, NOW);
        assertInstanceOf(Outcome.NewlyLocked.class, outcome);
        Outcome.NewlyLocked locked = (Outcome.NewlyLocked) outcome;
        assertEquals(5, locked.failedAttempts());
        assertEquals(15, locked.lockMinutes());
        assertEquals(NOW.plusMinutes(15), locked.lockUntil());
    }

    @Test
    void failedAttemptsAccumulateAndReportRemainingTries() {
        Outcome.Failed first = (Outcome.Failed) LoginPolicy.evaluate(
                new State(null, null, true), () -> false, NOW);
        assertEquals(1, first.failedAttempts());
        assertEquals(4, first.remainingAttempts());

        Outcome.Failed fourth = (Outcome.Failed) LoginPolicy.evaluate(
                new State(3, null, true), () -> false, NOW);
        assertEquals(4, fourth.failedAttempts());
        assertEquals(1, fourth.remainingAttempts());
    }

    @Test
    void lockedPeriodRejectsWithRemainingMinutesAndShortCircuitsPasswordCheck() {
        AtomicBoolean checked = new AtomicBoolean(false);
        Outcome outcome = LoginPolicy.evaluate(
                new State(0, NOW.plusMinutes(14), true), () -> {
                    checked.set(true);
                    return true;
                }, NOW);
        assertInstanceOf(Outcome.Locked.class, outcome);
        assertEquals(15, ((Outcome.Locked) outcome).remainingMinutes());
        assertFalse(checked.get(), "锁定校验应先于密码匹配");

        // 剩余 30 秒仍按向上取整且至少 1 分钟
        assertEquals(1, LoginPolicy.remainingMinutes(NOW, NOW.plusSeconds(30)));
        // lockedUntil == now 不再锁定
        assertEquals(new Outcome.Success(),
                LoginPolicy.evaluate(new State(2, NOW, true), () -> true, NOW));
        assertTrue(LoginPolicy.isLocked(NOW.plusSeconds(1), NOW));
        assertFalse(LoginPolicy.isLocked(null, NOW));
    }

    @Test
    void disabledAccountRejectedBeforePasswordCheck() {
        AtomicBoolean checked = new AtomicBoolean(false);
        Outcome outcome = LoginPolicy.evaluate(new State(0, null, false), () -> {
            checked.set(true);
            return true;
        }, NOW);
        assertInstanceOf(Outcome.Disabled.class, outcome);
        assertFalse(checked.get());
    }

    @Test
    void successOutcomeAllowsCounterAndLockClear() {
        Outcome outcome = LoginPolicy.evaluate(
                new State(4, NOW.minusSeconds(1), true), () -> true, NOW);
        assertEquals(new Outcome.Success(), outcome);
    }
}
