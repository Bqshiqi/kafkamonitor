package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import cn.com.cintel.kafkamonitor.service.consumption.DeclineHit;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 告警轮次编排的纯 Coordinator（ADR 0052）：以 typed 前态产出事件变更与 dispatch 决策。
 *
 * <p>无 Spring / DB / 真实时钟依赖；时间由调用方以 {@code now} 与 {@link Clock} 传入，
 * 阈值/持续时长/静默/冷却/抑制判定继续复用 ADR-0017 的 {@link AlertEvaluator} 契约，
 * 恢复与静默判定复用 ADR-0045 的 {@link AlertEventLifecycle}。
 * 唯一类型依赖为内存中的实体 POJO（{@link AlertEvent} / {@link AlertNotificationConfig}），
 * 不触发 JPA 持久化；落库与真实通知派发留在 {@code AlertEngineService}。
 */
public final class AlertRoundCoordinator {

    /** CONSUMPTION_DROP 的文案归属 drop 分派路径，不进 AlertMetricCatalog（见 ADR 0031） */
    private static final String DROP_METRIC_LABEL = "消费量骤降(%)";

    private final AlertEvaluator evaluator = new AlertEvaluator();

    /** 渠道选择计划：channelIds 逗号串每轮解码一次 */

    public record ChannelPlan(boolean all, List<String> ids) {
        public static ChannelPlan decode(String channelIds) {
            if (channelIds == null || channelIds.isBlank() || "ALL".equalsIgnoreCase(channelIds)) {
                return new ChannelPlan(true, List.of());
            }
            return new ChannelPlan(false, List.of(channelIds.split(",")));
        }
    }

    /** 规则在本轮的 typed 上下文（字段与 AlertRule 一一对应，含渠道计划） */
    public record RuleSpec(Long ruleId, String ruleName, String metricType, String severity,
                           String conditionOp, double threshold, int forMinutes,
                           boolean suppressRelated, ChannelPlan channelPlan) {

        public RuleSnapshot toSnapshot() {
            return new RuleSnapshot(String.valueOf(ruleId), conditionOp, threshold, forMinutes, metricType);
        }
    }

    /** 单条评估目标：普通指标只有值；消费骤降带 Topic/消费组与 typed 命中项 */
    public record Target(String topicName, String groupId, double value, DeclineHit hit) {
    }

    /** 单条事件变更 + 是否派发通知及目标渠道（渠道列表顺序与历史 resolveChannels 一致） */
    public record EventChange(AlertEvent event, boolean dispatch, List<AlertNotificationConfig> channels) {

        public static EventChange saveOnly(AlertEvent event) {
            return new EventChange(event, false, List.of());
        }

        public static EventChange dispatch(AlertEvent event, List<AlertNotificationConfig> channels) {
            return new EventChange(event, true, channels);
        }
    }

    /** 一轮规则×集群评估的纯产出：内存 breachStart 变更 + 事件变更/派发决策 */
    public record RoundOutcome(Map<String, LocalDateTime> breachStartPut,
                               Set<String> breachStartRemove,
                               List<EventChange> changes) {
    }

    /** 把 FIRING 事件按 aggKey 建索引（null aggKey 跳过，重复键保留首个，与历史一致） */
    public static Map<String, AlertEvent> indexFiringByAgg(List<AlertEvent> events) {
        Map<String, AlertEvent> firingByAgg = new HashMap<>();
        if (events == null) {
            return firingByAgg;
        }
        for (AlertEvent event : events) {
            if (event.getAggKey() != null) {
                firingByAgg.putIfAbsent(event.getAggKey(), event);
            }
        }
        return firingByAgg;
    }

    /** 从启用规则与 FIRING 事件解析「根源规则」处于 FIRING 的集群 */
    public static Set<String> resolveSuppressedClusters(List<RuleSpec> rules, List<AlertEvent> firingEvents) {
        Set<Long> suppressorIds = rules.stream()
                .filter(RuleSpec::suppressRelated)
                .map(RuleSpec::ruleId)
                .collect(Collectors.toSet());
        if (suppressorIds.isEmpty()) return Set.of();
        Set<String> clusters = new HashSet<>();
        if (firingEvents == null) return clusters;
        for (AlertEvent event : firingEvents) {
            if (event.getRuleId() != null && suppressorIds.contains(event.getRuleId())
                    && event.getClusterName() != null) {
                clusters.add(event.getClusterName());
            }
        }
        return clusters;
    }

    /** 按渠道计划过滤本轮已启用渠道（all 时原样返回，保持每目标最终渠道集合不变） */
    public static List<AlertNotificationConfig> selectChannels(ChannelPlan plan,
                                                               List<AlertNotificationConfig> enabled) {
        if (plan.all()) {
            return enabled;
        }
        return enabled.stream().filter(c -> plan.ids().contains(String.valueOf(c.getId()))).toList();
    }

    /**
     * 规划单轮规则×集群评估：先逐目标决策，再对本轮不再命中的聚合目标产出恢复变更。
     * <p>不修改传入的 {@code firingByAgg} / {@code breachStart}，变更以 {@link RoundOutcome} 返回。
     */
    public RoundOutcome planRound(RuleSpec rule, String cluster, LocalDateTime now, Clock clock,
                                  List<Target> targets, Map<String, AlertEvent> firingByAgg,
                                  Map<String, LocalDateTime> breachStart, boolean suppressNotify,
                                  long cooldownMinutes, List<AlertNotificationConfig> enabledChannels) {
        RuleSnapshot snapshot = rule.toSnapshot();
        List<AlertNotificationConfig> channels = selectChannels(rule.channelPlan(), enabledChannels);
        Map<String, LocalDateTime> breachStartPut = new LinkedHashMap<>();
        Set<String> breachStartRemove = new HashSet<>();
        List<EventChange> changes = new ArrayList<>();
        Set<String> firingKeys = new HashSet<>();

        for (Target target : targets) {
            AlertTargetKey targetKey = AlertTargetKey.of(
                    String.valueOf(rule.ruleId()), cluster, target.topicName(), target.groupId());
            String key = targetKey.breachKey();
            String agg = targetKey.aggKey();
            AlertEvent existing = firingByAgg.get(agg);
            LocalDateTime lastFired = existing == null ? null : existing.getLastFiredAt();
            AlertState state = new AlertState(breachStart.get(key), lastFired, false,
                    suppressNotify, cooldownMinutes);

            Decision decision = target.hit() != null
                    ? evaluator.evaluateRule(snapshot, target.hit(), state, clock)
                    : evaluator.evaluateRule(snapshot, target.value(), state, clock);

            if (decision.needResolve()) {
                breachStartRemove.add(key);
                continue;
            }
            // 仍处于阈值内：保留事件，不因未满足持续时长而误恢复
            firingKeys.add(agg);
            if (decision.breachStarted()) {
                breachStartPut.put(key, now);
                continue;
            }
            if (decision.firing()) {
                changes.add(handleFiring(rule, cluster, target, targetKey, now, suppressNotify,
                        existing, decision, channels));
            }
        }
        // 本轮不再命中的聚合目标：恢复事件
        for (Map.Entry<String, AlertEvent> e : firingByAgg.entrySet()) {
            if (!firingKeys.contains(e.getKey())) {
                AlertEventLifecycle.resolve(e.getValue(), now);
                changes.add(EventChange.saveOnly(e.getValue()));
            }
        }
        return new RoundOutcome(breachStartPut, breachStartRemove, changes);
    }

    private EventChange handleFiring(RuleSpec rule, String cluster, Target target, AlertTargetKey targetKey,
                                     LocalDateTime now, boolean suppressNotify, AlertEvent existing,
                                     Decision decision, List<AlertNotificationConfig> channels) {
        if (existing == null) {
            AlertEvent event = AlertEvent.builder()
                    .ruleId(rule.ruleId())
                    .ruleName(rule.ruleName())
                    .clusterName(cluster)
                    .metricType(rule.metricType())
                    .aggKey(targetKey.aggKey())
                    .topicName(target.topicName())
                    .groupId(target.groupId())
                    .severity(rule.severity())
                    .conditionOp(rule.conditionOp())
                    .metricValue(target.value())
                    .threshold(rule.threshold())
                    .message(buildMessage(rule, cluster, target))
                    .status(AlertEventLifecycle.FIRING)
                    .occurrenceCount(1)
                    .suppressed(suppressNotify)
                    .suppressedCount(suppressNotify ? 1 : 0)
                    .firstFiredAt(now)
                    .lastFiredAt(now)
                    .build();
            event.setNotifiedChannels("");
            return decision.shouldDispatch() ? EventChange.dispatch(event, channels)
                    : EventChange.saveOnly(event);
        }
        existing.setMetricValue(target.value());
        existing.setMessage(buildMessage(rule, cluster, target));
        existing.setLastFiredAt(now);
        existing.setOccurrenceCount((existing.getOccurrenceCount() == null ? 1 : existing.getOccurrenceCount()) + 1);
        if (suppressNotify) {
            existing.setSuppressed(true);
            existing.setSuppressedCount((existing.getSuppressedCount() == null ? 0 : existing.getSuppressedCount()) + 1);
            return EventChange.saveOnly(existing);
        }
        existing.setSuppressed(false);
        return decision.shouldDispatch() ? EventChange.dispatch(existing, channels)
                : EventChange.saveOnly(existing);
    }

    private static String buildMessage(RuleSpec rule, String cluster, Target target) {
        String op = switch (rule.conditionOp()) {
            case "GTE" -> "≥";
            case "LT" -> "<";
            case "LTE" -> "≤";
            case "EQ" -> "=";
            default -> ">";
        };
        if (target.topicName() != null) {
            return String.format("集群 [%s] Topic [%s] 消费组 [%s] 消费量骤降 %.1f%% %s 阈值 %.1f%%（规则：%s）",
                    cluster, target.topicName(), target.groupId() == null ? "-" : target.groupId(),
                    target.value(), op, rule.threshold(), rule.ruleName());
        }
        String label = "CONSUMPTION_DROP".equals(rule.metricType())
                ? DROP_METRIC_LABEL
                : AlertMetricCatalog.label(rule.metricType());
        return String.format("集群 [%s] 指标 [%s] 当前值 %.2f %s 阈值 %.2f（规则：%s）",
                cluster, label, target.value(), op, rule.threshold(), rule.ruleName());
    }
}
