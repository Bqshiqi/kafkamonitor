package cn.com.cintel.kafkamonitor.service.alert;

import java.time.LocalDateTime;

/**
 * 单条规则 × 单个目标的 typed 前态：由 Engine 从内存 Map 与 DB 聚合后传入 Evaluator。
 *
 * <p>Evaluator 不持有 Map/DB：跨轮次的 {@code breachStart} 由 Engine 维护，
 * 这里只承载当前目标所需的最小快照，便于固定 Clock 构造前态做纯单测。
 */
public record AlertState(LocalDateTime breachStart,
                         LocalDateTime lastFiredAt,
                         boolean silenced,
                         boolean suppressed,
                         long cooldownMinutes) {

    /** 与 AlertEngineService 的历史常量一致：重新通知冷却 30 分钟。 */
    public static final long DEFAULT_COOLDOWN_MINUTES = 30L;

    public AlertState(LocalDateTime breachStart, LocalDateTime lastFiredAt) {
        this(breachStart, lastFiredAt, false, false, DEFAULT_COOLDOWN_MINUTES);
    }

    public AlertState(LocalDateTime breachStart, LocalDateTime lastFiredAt, boolean suppressed) {
        this(breachStart, lastFiredAt, false, suppressed, DEFAULT_COOLDOWN_MINUTES);
    }

    public static AlertState inSilence() {
        return new AlertState(null, null, true, false, DEFAULT_COOLDOWN_MINUTES);
    }
}
