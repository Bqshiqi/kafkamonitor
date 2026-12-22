package cn.com.cintel.kafkamonitor.service.alert;

/**
 * 告警规则的 typed 快照：只保留评估所需的纯字段，不依赖 JPA 实体。
 *
 * <p>由 {@code AlertEngineService} 从 {@code AlertRule} 解包后传入，
 * 使 {@link AlertEvaluator} 与持久化层解耦。
 */
public record RuleSnapshot(String ruleId,
                           String conditionOp,
                           double threshold,
                           int forMinutes,
                           String metricType) {

    public RuleSnapshot(String ruleId, String conditionOp, double threshold, int forMinutes) {
        this(ruleId, conditionOp, threshold, forMinutes, null);
    }
}
