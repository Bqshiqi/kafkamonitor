package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import cn.com.cintel.kafkamonitor.entity.AlertRule;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.AlertNotificationConfigRepository;
import cn.com.cintel.kafkamonitor.repository.AlertRuleRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * 告警引擎：定时评估启用的告警规则，命中后生成告警事件并通过配置渠道发送通知。
 *
 * <p>两个横向能力：
 * <ul>
 *   <li><b>聚合</b>：事件以 {@code aggKey=规则|集群|Topic|消费组} 去重，触发期间只保留一条，
 *       累计 {@code occurrenceCount}，并按冷却时间合并外发；</li>
 *   <li><b>抑制</b>：配置了 {@code suppressRelated} 的规则一旦处于 FIRING，同集群其它规则产生的事件
 *       只记录不发通知（{@code suppressed=true}），用于根源告警压制派生告警。</li>
 * </ul>
 */
@Service
@EnableScheduling
public class AlertEngineService {

    private static final Logger log = LoggerFactory.getLogger(AlertEngineService.class);

    /** 重新通知冷却时间（分钟）：同一告警事件最多每 30 分钟再次外发通知 */
    private static final long RENOTIFY_COOLDOWN_MIN = 30;

    /** 单规则单集群单轮最多产生的聚合事件数，避免骤降类指标大面积命中造成风暴 */
    private static final int MAX_TARGETS_PER_RULE = 20;

    /** 消费量骤降检测：基线窗口（小时） */
    private static final int DROP_BASELINE_HOURS = 6;

    /** 消费量骤降检测：最小基线量（条/小时），低于该值不判定 */
    private static final long DROP_MIN_BASELINE = 100L;

    private final AlertRuleRepository alertRuleRepository;
    private final AlertEventRepository alertEventRepository;
    private final AlertNotificationConfigRepository notificationConfigRepository;
    private final MetricsSnapshotRepository metricsSnapshotRepository;
    private final BrokerNodeRepository brokerNodeRepository;
    private final KafkaClusterRepository kafkaClusterRepository;
    private final NotificationService notificationService;
    private final ConsumptionStatService consumptionStatService;

    /** 规则命中（持续中）的起始时间，key = ruleId:cluster:topic:group */
    private final Map<String, LocalDateTime> breachStart = new ConcurrentHashMap<>();

    public AlertEngineService(AlertRuleRepository alertRuleRepository,
                             AlertEventRepository alertEventRepository,
                             AlertNotificationConfigRepository notificationConfigRepository,
                             MetricsSnapshotRepository metricsSnapshotRepository,
                             BrokerNodeRepository brokerNodeRepository,
                             KafkaClusterRepository kafkaClusterRepository,
                             NotificationService notificationService,
                             ConsumptionStatService consumptionStatService) {
        this.alertRuleRepository = alertRuleRepository;
        this.alertEventRepository = alertEventRepository;
        this.notificationConfigRepository = notificationConfigRepository;
        this.metricsSnapshotRepository = metricsSnapshotRepository;
        this.brokerNodeRepository = brokerNodeRepository;
        this.kafkaClusterRepository = kafkaClusterRepository;
        this.notificationService = notificationService;
        this.consumptionStatService = consumptionStatService;
    }

    /**
     * 已恢复告警事件的保留天数（与「清理已恢复事件」手动接口口径一致）。
     */
    private static final int RESOLVED_EVENT_RETENTION_DAYS = 7;

    /**
     * 每天清理已恢复且超过保留期的告警事件。
     *
     * <p>原先只有手动接口可触发（且因缺少 {@code @Modifying} 一直失败），
     * 事件表长期只增不减，列表查询会越来越慢，故改为每日自动清理。
     */
    @Scheduled(cron = "0 40 3 * * ?")
    public void cleanupResolvedEvents() {
        try {
            int deleted = alertEventRepository.deleteResolvedBefore(
                    LocalDateTime.now().minusDays(RESOLVED_EVENT_RETENTION_DAYS));
            if (deleted > 0) {
                log.info("清理已恢复告警事件 {} 条（保留 {} 天）", deleted, RESOLVED_EVENT_RETENTION_DAYS);
            }
        } catch (Exception e) {
            log.warn("清理已恢复告警事件失败: {}", e.getMessage());
        }
    }

    @Scheduled(fixedDelay = 60000, initialDelay = 25000)
    public void evaluate() {
        List<AlertRule> rules = alertRuleRepository.findByEnabledTrue();
        if (rules.isEmpty()) return;
        LocalDateTime now = LocalDateTime.now();
        // 存在处于 FIRING 的「根源规则」的集群：其下其它规则只记录不通知
        Set<String> suppressedClusters = resolveSuppressedClusters(rules);
        for (AlertRule rule : rules) {
            // 静默（维护窗口）内跳过评估：不产生新事件、不发通知、也不自动恢复
            if (isSilenced(rule, now)) {
                breachStart.keySet().removeIf(k -> k.startsWith(rule.getId() + ":"));
                continue;
            }
            for (String cluster : resolveClusters(rule.getClusterScope())) {
                boolean suppress = !Boolean.TRUE.equals(rule.getSuppressRelated())
                        && suppressedClusters.contains(cluster);
                try {
                    evaluateRule(rule, cluster, now, suppress);
                } catch (Exception e) {
                    log.debug("评估规则 {} 集群 {} 失败: {}", rule.getRuleName(), cluster, e.getMessage());
                }
            }
        }
    }

    /** 逐规则、逐集群评估，支持一条规则产生多个目标（消费骤降按 Topic/组） */
    private void evaluateRule(AlertRule rule, String cluster, LocalDateTime now, boolean suppressNotify) {
        List<AlertTarget> targets = resolveTargets(rule, cluster);
        Set<String> firingKeys = new HashSet<>();
        for (AlertTarget target : targets) {
            boolean breached = compare(target.value, rule);
            String key = breachKey(rule, cluster, target);
            if (!breached) {
                breachStart.remove(key);
                continue;
            }
            // 仍处于阈值内：保留事件，不因未满足持续时长而误恢复
            firingKeys.add(aggKey(rule, cluster, target));
            LocalDateTime since = breachStart.get(key);
            if (since == null) {
                breachStart.put(key, now);
                continue;
            }
            long sustained = Duration.between(since, now).toMinutes();
            if (sustained >= rule.getForMinutes()) {
                handleFiring(rule, cluster, target, now, suppressNotify);
            }
        }
        // 本轮不再命中的聚合目标：恢复事件
        for (AlertEvent event : alertEventRepository
                .findByRuleIdAndClusterNameAndStatus(rule.getId(), cluster, "FIRING")) {
            if (event.getAggKey() == null || !firingKeys.contains(event.getAggKey())) {
                resolveEvent(event);
            }
        }
    }

    /** 规则是否处于静默窗口内（未到期） */
    private boolean isSilenced(AlertRule rule, LocalDateTime now) {
        return rule.getSilenceUntil() != null && rule.getSilenceUntil().isAfter(now);
    }

    private void handleFiring(AlertRule rule, String cluster, AlertTarget target, LocalDateTime now, boolean suppressNotify) {
        String key = aggKey(rule, cluster, target);
        AlertEvent existing = alertEventRepository
                .findFirstByAggKeyAndStatusOrderByLastFiredAtDesc(key, "FIRING")
                .orElse(null);
        if (existing == null) {
            AlertEvent event = AlertEvent.builder()
                    .ruleId(rule.getId())
                    .ruleName(rule.getRuleName())
                    .clusterName(cluster)
                    .metricType(rule.getMetricType())
                    .aggKey(key)
                    .topicName(target.topicName)
                    .groupId(target.groupId)
                    .severity(rule.getSeverity())
                    .conditionOp(rule.getConditionOp())
                    .metricValue(target.value)
                    .threshold(rule.getThreshold())
                    .message(buildMessage(rule, cluster, target))
                    .status("FIRING")
                    .occurrenceCount(1)
                    .suppressed(suppressNotify)
                    .suppressedCount(suppressNotify ? 1 : 0)
                    .firstFiredAt(now)
                    .lastFiredAt(now)
                    .build();
            String notified = suppressNotify ? "" : dispatch(event, rule);
            event.setNotifiedChannels(notified);
            alertEventRepository.save(event);
        } else {
            LocalDateTime lastFired = existing.getLastFiredAt();
            existing.setMetricValue(target.value);
            existing.setMessage(buildMessage(rule, cluster, target));
            existing.setLastFiredAt(now);
            existing.setOccurrenceCount((existing.getOccurrenceCount() == null ? 1 : existing.getOccurrenceCount()) + 1);
            if (suppressNotify) {
                existing.setSuppressed(true);
                existing.setSuppressedCount((existing.getSuppressedCount() == null ? 0 : existing.getSuppressedCount()) + 1);
            } else {
                existing.setSuppressed(false);
                long sinceLast = lastFired != null ? Duration.between(lastFired, now).toMinutes() : 999;
                if (sinceLast >= RENOTIFY_COOLDOWN_MIN) {
                    String notified = dispatch(existing, rule);
                    existing.setNotifiedChannels(notified);
                }
            }
            alertEventRepository.save(existing);
        }
    }

    private void resolveEvent(AlertEvent event) {
        event.setStatus("RESOLVED");
        event.setResolvedAt(LocalDateTime.now());
        alertEventRepository.save(event);
    }

    /** 发送通知，返回已通知渠道名称（逗号分隔） */
    private String dispatch(AlertEvent event, AlertRule rule) {
        List<AlertNotificationConfig> channels = resolveChannels(rule.getChannelIds());
        List<String> notified = new ArrayList<>();
        for (AlertNotificationConfig cfg : channels) {
            try {
                notificationService.send(event, cfg);
                notified.add(cfg.getName());
            } catch (Exception e) {
                log.warn("通知发送失败(channel={}): {}", cfg.getName(), e.getMessage());
            }
        }
        return String.join(",", notified);
    }

    private List<AlertNotificationConfig> resolveChannels(String channelIds) {
        List<AlertNotificationConfig> all = notificationConfigRepository.findByEnabledTrue();
        if (channelIds == null || channelIds.isBlank() || "ALL".equalsIgnoreCase(channelIds)) {
            return all;
        }
        List<String> ids = List.of(channelIds.split(","));
        return all.stream().filter(c -> ids.contains(String.valueOf(c.getId()))).toList();
    }

    private List<String> resolveClusters(String scope) {
        if (scope == null || "ALL".equalsIgnoreCase(scope)) {
            return kafkaClusterRepository.findByEnabledTrue().stream().map(KafkaCluster::getClusterName).toList();
        }
        return List.of(scope);
    }

    /** 收集「根源规则」处于 FIRING 的集群 */
    private Set<String> resolveSuppressedClusters(List<AlertRule> rules) {
        Set<Long> suppressorIds = rules.stream()
                .filter(r -> Boolean.TRUE.equals(r.getSuppressRelated()))
                .map(AlertRule::getId)
                .collect(Collectors.toSet());
        if (suppressorIds.isEmpty()) return Set.of();
        Set<String> clusters = new HashSet<>();
        for (AlertEvent event : alertEventRepository.findByStatus("FIRING")) {
            if (event.getRuleId() != null && suppressorIds.contains(event.getRuleId())
                    && event.getClusterName() != null) {
                clusters.add(event.getClusterName());
            }
        }
        return clusters;
    }

    /** 解析规则在本集群下的评估目标（普通指标单目标，消费骤降按 Topic/组多目标） */
    private List<AlertTarget> resolveTargets(AlertRule rule, String cluster) {
        if ("CONSUMPTION_DROP".equals(rule.getMetricType())) {
            return resolveDropTargets(rule, cluster);
        }
        Double value = resolveValue(cluster, rule.getMetricType());
        if (value == null) return List.of();
        return List.of(new AlertTarget(null, null, value));
    }

    /** 消费量骤降：复用统计服务的检测结果，阈值换算为降幅比例 */
    private List<AlertTarget> resolveDropTargets(AlertRule rule, String cluster) {
        double thresholdRatio = Math.max(0.01, Math.min(rule.getThreshold() / 100.0, 1.0));
        Map<String, Object> report = consumptionStatService.declineReport(
                cluster, null, null, DROP_BASELINE_HOURS, thresholdRatio, DROP_MIN_BASELINE);
        Object items = report.get("items");
        if (!(items instanceof List<?> list)) return List.of();

        List<AlertTarget> targets = new ArrayList<>();
        for (Object item : list) {
            if (targets.size() >= MAX_TARGETS_PER_RULE) break;
            if (!(item instanceof Map<?, ?> m) || m.get("dropPercent") == null) continue;
            String topic = m.get("topicName") == null ? null : String.valueOf(m.get("topicName"));
            String group = m.get("groupId") == null ? null : String.valueOf(m.get("groupId"));
            double drop = ((Number) m.get("dropPercent")).doubleValue();
            targets.add(new AlertTarget(topic, group, drop));
        }
        return targets;
    }

    private Double resolveValue(String cluster, String metricType) {
        return switch (metricType) {
            case "CONSUMER_LAG_TOTAL" -> latest(cluster, "consumer_lag_total");
            case "UNDER_REPLICATED_PARTITIONS" -> latest(cluster, "under_replicated_partitions");
            case "OFFLINE_PARTITIONS" -> latest(cluster, "offline_partitions");
            case "REBALANCE_ACTIVE" -> latest(cluster, "rebalance_active");
            case "DISK_USAGE" -> latest(cluster, "disk_usage");
            case "PERF_LATENCY_AVG" -> latest(cluster, "perf_latency_avg");
            case "BROKER_OFFLINE_COUNT" -> brokerOfflineCount(cluster);
            case "ONLINE_RATIO" -> onlineRatio(cluster);
            default -> null;
        };
    }

    private Double latest(String cluster, String type) {
        MetricsSnapshot s = metricsSnapshotRepository
                .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(cluster, type, "cluster");
        return s != null ? s.getMetricValue() : null;
    }

    private Double brokerOfflineCount(String cluster) {
        List<BrokerNode> nodes = brokerNodeRepository.findByClusterName(cluster);
        long offline = nodes.stream().filter(n -> !"online".equals(n.getStatus())).count();
        return (double) offline;
    }

    private Double onlineRatio(String cluster) {
        List<BrokerNode> nodes = brokerNodeRepository.findByClusterName(cluster);
        if (nodes.isEmpty()) return null;
        long online = nodes.stream().filter(n -> "online".equals(n.getStatus())).count();
        return Math.round(online * 1000.0 / nodes.size()) / 10.0;
    }

    private boolean compare(Double value, AlertRule rule) {
        double t = rule.getThreshold();
        return switch (rule.getConditionOp()) {
            case "GTE" -> value >= t;
            case "LT" -> value < t;
            case "LTE" -> value <= t;
            case "EQ" -> Math.abs(value - t) < 1e-6;
            default -> value > t; // GT
        };
    }

    /** 事件聚合键：规则|集群|Topic|消费组 */
    private String aggKey(AlertRule rule, String cluster, AlertTarget target) {
        return rule.getId() + "|" + cluster + "|"
                + (target.topicName == null ? "" : target.topicName) + "|"
                + (target.groupId == null ? "" : target.groupId);
    }

    private String breachKey(AlertRule rule, String cluster, AlertTarget target) {
        return rule.getId() + ":" + cluster + ":"
                + (target.topicName == null ? "" : target.topicName) + ":"
                + (target.groupId == null ? "" : target.groupId);
    }

    private String buildMessage(AlertRule rule, String cluster, AlertTarget target) {
        String op = switch (rule.getConditionOp()) {
            case "GTE" -> "≥";
            case "LT" -> "<";
            case "LTE" -> "≤";
            case "EQ" -> "=";
            default -> ">";
        };
        if (target.topicName != null) {
            return String.format("集群 [%s] Topic [%s] 消费组 [%s] 消费量骤降 %.1f%% %s 阈值 %.1f%%（规则：%s）",
                    cluster, target.topicName, target.groupId == null ? "-" : target.groupId,
                    target.value, op, rule.getThreshold(), rule.getRuleName());
        }
        return String.format("集群 [%s] 指标 [%s] 当前值 %.2f %s 阈值 %.2f（规则：%s）",
                cluster, metricLabel(rule.getMetricType()), target.value, op, rule.getThreshold(), rule.getRuleName());
    }

    private String metricLabel(String type) {
        return switch (type) {
            case "CONSUMER_LAG_TOTAL" -> "消费者组总积压";
            case "UNDER_REPLICATED_PARTITIONS" -> "副本不足分区数";
            case "OFFLINE_PARTITIONS" -> "离线分区数";
            case "REBALANCE_ACTIVE" -> "重平衡活跃";
            case "DISK_USAGE" -> "磁盘使用率(%)";
            case "PERF_LATENCY_AVG" -> "平均请求延迟(ms)";
            case "BROKER_OFFLINE_COUNT" -> "离线Broker数";
            case "ONLINE_RATIO" -> "Broker在线率(%)";
            case "CONSUMPTION_DROP" -> "消费量骤降(%)";
            default -> type;
        };
    }

    /** 单个评估目标：普通指标只有值；消费骤降带 Topic/消费组 */
    private static final class AlertTarget {
        private final String topicName;
        private final String groupId;
        private final double value;

        private AlertTarget(String topicName, String groupId, double value) {
            this.topicName = topicName;
            this.groupId = groupId;
            this.value = value;
        }
    }
}
