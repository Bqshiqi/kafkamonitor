package cn.com.cintel.kafkamonitor.security;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.function.BooleanSupplier;

/**
 * 登录失败计数与锁定状态机（ADR-0064）：纯 Java，无 Spring / DB 依赖。
 * 单次 evaluate 消费单一 now；密码匹配惰性求值，保持「先锁定/禁用校验，再校验密码」顺序。
 */
public final class LoginPolicy {

    /** 连续失败达到该次数即锁定 */
    public static final int MAX_FAILED_ATTEMPTS = 5;
    /** 锁定时长（分钟） */
    public static final int LOCK_MINUTES = 15;

    private LoginPolicy() {
    }

    /** 状态快照：仅保留与判定相关的字段，不依赖 JPA 实体。 */
    public record State(Integer failedAttempts, LocalDateTime lockedUntil, Boolean enabled) {
    }

    public sealed interface Outcome permits Outcome.Locked, Outcome.Disabled,
            Outcome.Failed, Outcome.NewlyLocked, Outcome.Success {

        /** 锁定期内拒绝，附剩余分钟。 */
        record Locked(long remainingMinutes) implements Outcome {
        }

        /** 账户已禁用。 */
        record Disabled() implements Outcome {
        }

        /** 密码错误但未达锁定阈值。 */
        record Failed(int failedAttempts, int remainingAttempts) implements Outcome {
        }

        /** 第 5 次失败触发新锁定。 */
        record NewlyLocked(int failedAttempts, int lockMinutes, LocalDateTime lockUntil) implements Outcome {
        }

        /** 密码正确，可清零计数并登录。 */
        record Success() implements Outcome {
        }
    }

    public static Outcome evaluate(State state, BooleanSupplier passwordMatches, LocalDateTime now) {
        if (isLocked(state.lockedUntil(), now)) {
            return new Outcome.Locked(remainingMinutes(now, state.lockedUntil()));
        }
        if (!Boolean.TRUE.equals(state.enabled())) {
            return new Outcome.Disabled();
        }
        if (!passwordMatches.getAsBoolean()) {
            int failed = (state.failedAttempts() == null ? 0 : state.failedAttempts()) + 1;
            if (failed >= MAX_FAILED_ATTEMPTS) {
                return new Outcome.NewlyLocked(failed, LOCK_MINUTES, now.plusMinutes(LOCK_MINUTES));
            }
            return new Outcome.Failed(failed, MAX_FAILED_ATTEMPTS - failed);
        }
        return new Outcome.Success();
    }

    public static boolean isLocked(LocalDateTime lockedUntil, LocalDateTime now) {
        return lockedUntil != null && lockedUntil.isAfter(now);
    }

    /** 剩余分钟向上取整且至少 1 分钟，与原实现逐字一致。 */
    public static long remainingMinutes(LocalDateTime now, LocalDateTime lockedUntil) {
        return Math.max(1, Duration.between(now, lockedUntil).toMinutes() + 1);
    }
}
