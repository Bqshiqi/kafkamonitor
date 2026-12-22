package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.service.consumption.DeclineHit;

import java.time.Clock;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * 告警评估的纯状态机：无状态、无 Spring 依赖、不碰 Map/DB/真实时钟。
 *
 * <p>所有外部状态由调用方以 {@link RuleSnapshot} / {@link AlertState} / {@link Clock} 传入，
 * 输出 {@link Decision}；取数、落库与通知一律留在 {@code AlertEngineService}。
 * 时间只通过注入的 {@code clock} 读取（{@link LocalDateTime#now(Clock)}），便于固定时钟单测。
 */
public final class AlertEvaluator {

    /** 骤降命中状态；只有 HIT 参与评估，INSUFFICIENT/NORMAL 视为未命中（修复误报）。 */
    public static final String STATUS_HIT = "HIT";

    private static final String REASON_SILENCED = "silenced";
    private static final String REASON_NOT_MET = "condition_not_met";
    private static final String REASON_BREACH_STARTED = "breach_started";
    private static final String REASON_SUSTAINING = "sustaining";
    private static final String REASON_DROP_NOT_HIT = "drop_not_hit";
    private static final String REASON_SUPPRESSED = "suppressed";
    private static final String REASON_COOLING_DOWN = "cooling_down";
    private static final String REASON_FIRING = "firing";

    /**
     * 阈值比较（纯函数）：GT / GTE / LT / LTE / EQ，与历史 compare 语义一致，EQ 用 1e-6 容差。
     */
    public boolean evaluateCondition(double value, double threshold, String conditionOp) {
        return switch (conditionOp == null ? "GT" : conditionOp) {
            case "GTE" -> value >= threshold;
            case "LT" -> value < threshold;
            case "LTE" -> value <= threshold;
            case "EQ" -> Math.abs(value - threshold) < 1e-6;
            default -> value > threshold; // GT
        };
    }

    /** 骤降判定是否可参与告警：仅 status==HIT。 */
    public boolean isHit(DeclineHit hit) {
        return hit != null && STATUS_HIT.equals(hit.status());
    }

    /**
     * 骤降专用入口：非 HIT 直接 resolve（视为未命中），HIT 按其 dropPercent 走通用评估。
     */
    public Decision evaluateRule(RuleSnapshot rule, DeclineHit hit, AlertState state, Clock clock) {
        if (!isHit(hit)) {
            return Decision.resolve(REASON_DROP_NOT_HIT);
        }
        return evaluateRule(rule, hit.dropPercent(), state, clock);
    }

    /**
     * 通用评估入口（单条规则 × 单个目标）：
     * 静默 → 不动作；条件不满足 → resolve；首次命中 → startBreach；
     * 未达持续时长 → 保持；达到 → firing（dispatch 受 suppress 与冷却约束）。
     */
    public Decision evaluateRule(RuleSnapshot rule, double metricValue, AlertState state, Clock clock) {
        Objects.requireNonNull(rule, "rule");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(clock, "clock");

        if (state.silenced()) {
            return Decision.none(REASON_SILENCED);
        }
        if (!evaluateCondition(metricValue, rule.threshold(), rule.conditionOp())) {
            return Decision.resolve(REASON_NOT_MET);
        }

        LocalDateTime now = LocalDateTime.now(clock);
        LocalDateTime since = state.breachStart();
        if (since == null) {
            return Decision.startBreach();
        }
        long sustained = Duration.between(since, now).toMinutes();
        if (sustained < rule.forMinutes()) {
            return Decision.none(REASON_SUSTAINING);
        }

        boolean dispatch = dispatchAllowed(state, now);
        String reason = dispatch ? REASON_FIRING : (state.suppressed() ? REASON_SUPPRESSED : REASON_COOLING_DOWN);
        return Decision.fire(reason, dispatch);
    }

    /** 抑制集群只记录不通知；冷却窗口内不重复外发（lastFiredAt 为空视为可发）。 */
    private boolean dispatchAllowed(AlertState state, LocalDateTime now) {
        if (state.suppressed()) {
            return false;
        }
        LocalDateTime last = state.lastFiredAt();
        if (last == null) {
            return true;
        }
        return Duration.between(last, now).toMinutes() >= state.cooldownMinutes();
    }
}
