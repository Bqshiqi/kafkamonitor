package cn.com.cintel.kafkamonitor.service;

import java.time.Clock;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;

/**
 * 保留期清理水位与节流时钟一致性纯核（ADR-0067）：纯 Java，无 Spring / DB 依赖。
 *
 * <p>收口 4 处 scheduled 清理共用的保留天数归一化、日界水位、滚动水位与按间隔节流判定；
 * 所有时间均通过调用方注入的 {@link Clock} / {@link LocalDateTime} 取得，便于固定时钟单测。
 */
public final class RetentionCutoff {

    private RetentionCutoff() {
    }

    /** 保留天数至少为 1，与原四处 {@code Math.max(days, 1)} 语义一致。 */
    public static int normalizeDays(int days) {
        return Math.max(days, 1);
    }

    /** 注入时钟所在时区的当日零点。 */
    public static LocalDateTime dayStartCutoff(Clock clock) {
        return LocalDate.now(clock).atStartOfDay();
    }

    /** 保留 {@code days} 天的日界水位：当日零点向前推 normalizeDays(days) 天。 */
    public static LocalDateTime dayStartCutoff(Clock clock, int days) {
        return dayStartCutoff(clock).minusDays(normalizeDays(days));
    }

    /** 滚动保留水位：{@code now - normalizeDays(days) 天}，非日界对齐。 */
    public static LocalDateTime rollingCutoff(LocalDateTime now, int days) {
        return now.minusDays(normalizeDays(days));
    }

    /** 按固定时长滚动的水位（如指标保留 24 小时）。 */
    public static LocalDateTime rollingCutoff(LocalDateTime now, Duration window) {
        return now.minus(window);
    }

    /** 是否到达节流间隔：{@code nowMs - lastMs >= intervalMs}。 */
    public static boolean isDue(Clock clock, long lastMs, long intervalMs) {
        return clock.millis() - lastMs >= intervalMs;
    }
}
