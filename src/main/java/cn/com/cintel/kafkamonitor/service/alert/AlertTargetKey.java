package cn.com.cintel.kafkamonitor.service.alert;

/**
 * 告警目标键：规则 / 集群 / Topic / 消费组四元组的 typed 表示。
 *
 * <p>统一聚合键与内存持续命中键的拼接，格式与既有落库契约完全一致：
 * {@code aggKey = ruleId|cluster|topic|group}（落库 {@code alert_event.agg_key}），
 * {@code breachKey = ruleId:cluster:topic:group}（仅内存 {@code breachStart}）。
 * null 字段一律规范化为空串；纯 Java，无 Spring 依赖。
 */
public record AlertTargetKey(String ruleId, String cluster, String topic, String group) {

    public AlertTargetKey {
        ruleId = normalize(ruleId);
        cluster = normalize(cluster);
        topic = normalize(topic);
        group = normalize(group);
    }

    public static AlertTargetKey of(String ruleId, String cluster, String topic, String group) {
        return new AlertTargetKey(ruleId, cluster, topic, group);
    }

    /** 事件聚合键（落库口径）：ruleId|cluster|topic|group。 */
    public String aggKey() {
        return String.join("|", ruleId, cluster, topic, group);
    }

    /** 内存持续命中键：ruleId:cluster:topic:group。 */
    public String breachKey() {
        return String.join(":", ruleId, cluster, topic, group);
    }

    /** 静默清理 {@code breachStart} 时使用的规则前缀（对应 breachKey 的 ruleId 段）。 */
    public static String silencePrefix(String ruleId) {
        return normalize(ruleId) + ":";
    }

    private static String normalize(String value) {
        return value == null ? "" : value;
    }
}
