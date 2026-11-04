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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 告警引擎：定时评估启用的告警规则，命中后生成告警事件并通过配置渠道发送通知。
 */
@Service
@EnableScheduling
public class AlertEngineService {

    private static final Logger log = LoggerFactory.getLogger(AlertEngineService.class);

    /** 重新通知冷却时间（分钟）：同一告警事件最多每 30 分钟再次外发通知 */
    private static final long RENOTIFY_COOLDOWN_MIN = 30;

    private final AlertRuleRepository alertRuleRepository;
    private final AlertEventRepository alertEventRepository;
    private final AlertNotificationConfigRepository notificationConfigRepository;
    private final MetricsSnapshotRepository metricsSnapshotRepository;
    private final BrokerNodeRepository brokerNodeRepository;
    private final KafkaClusterRepository kafkaClusterRepository;
    private final NotificationService notificationService;

    /** 规则命中（持续中）的起始时间，key = ruleId:cluster */
    private final Map<String, LocalDateTime> breachStart = new ConcurrentHashMap<>();

    public AlertEngineService(AlertRuleRepository alertRuleRepository,
                             AlertEventRepository alertEventRepository,
                             AlertNotificationConfigRepository notificationConfigRepository,
                             MetricsSnapshotRepository metricsSnapshotRepository,
                             BrokerNodeRepository brokerNodeRepository,
                             KafkaClusterRepository kafkaClusterRepository,
                             NotificationService notificationService) {
        this.alertRuleRepository = alertRuleRepository;
        this.alertEventRepository = alertEventRepository;
        this.notificationConfigRepository = notificationConfigRepository;
        this.metricsSnapshotRepository = metricsSnapshotRepository;
        this.brokerNodeRepository = brokerNodeRepository;
        this.kafkaClusterRepository = kafkaClusterRepository;
        this.notificationService = notificationService;
    }

    @Scheduled(fixedDelay = 60000, initialDelay = 25000)
    public void evaluate() {
        List<AlertRule> rules = alertRuleRepository.findByEnabledTrue();
        if (rules.isEmpty()) return;
        LocalDateTime now = LocalDateTime.now();
        for (AlertRule rule : rules) {
            // 静默（维护窗口）内跳过评估：不产生新事件、不发通知、也不自动恢复
            if (isSilenced(rule, now)) {
                breachStart.keySet().removeIf(k -> k.startsWith(rule.getId() + ":"));
                continue;
            }
            List<String> clusters = resolveClusters(rule.getClusterScope());
            for (String cluster : clusters) {
                try {
                    Double value = resolveValue(cluster, rule.getMetricType());
                    boolean breached = value != null && compare(value, rule);
                    String key = rule.getId() + ":" + cluster;
                    if (breached) {
                        LocalDateTime since = breachStart.get(key);
                        if (since == null) {
                            breachStart.put(key, now);
                            continue;
                        }
                        long sustained = Duration.between(since, now).toMinutes();
                        if (sustained >= rule.getForMinutes()) {
                            handleFiring(rule, cluster, value, now);
                        }
                    } else {
                        breachStart.remove(key);
                        alertEventRepository
                                .findFirstByRuleIdAndClusterNameAndStatusOrderByLastFiredAtDesc(rule.getId(), cluster, "FIRING")
                                .ifPresent(this::resolveEvent);
                    }
                } catch (Exception e) {
                    log.debug("评估规则 {} 集群 {} 失败: {}", rule.getRuleName(), cluster, e.getMessage());
                }
            }
        }
    }

    /** 规则是否处于静默窗口内（未到期） */
    private boolean isSilenced(AlertRule rule, LocalDateTime now) {
        return rule.getSilenceUntil() != null && rule.getSilenceUntil().isAfter(now);
    }

    private void handleFiring(AlertRule rule, String cluster, Double value, LocalDateTime now) {
        AlertEvent existing = alertEventRepository
                .findFirstByRuleIdAndClusterNameAndStatusOrderByLastFiredAtDesc(rule.getId(), cluster, "FIRING")
                .orElse(null);
        if (existing == null) {
            AlertEvent event = AlertEvent.builder()
                    .ruleId(rule.getId())
                    .ruleName(rule.getRuleName())
                    .clusterName(cluster)
                    .metricType(rule.getMetricType())
                    .severity(rule.getSeverity())
                    .conditionOp(rule.getConditionOp())
                    .metricValue(value)
                    .threshold(rule.getThreshold())
                    .message(buildMessage(rule, cluster, value))
                    .status("FIRING")
                    .firstFiredAt(now)
                    .lastFiredAt(now)
                    .build();
            String notified = dispatch(event, rule);
            event.setNotifiedChannels(notified);
            alertEventRepository.save(event);
        } else {
            existing.setMetricValue(value);
            existing.setLastFiredAt(now);
            long sinceLast = existing.getLastFiredAt() != null
                    ? Duration.between(existing.getLastFiredAt(), now).toMinutes() : 999;
            if (sinceLast >= RENOTIFY_COOLDOWN_MIN) {
                String notified = dispatch(existing, rule);
                existing.setNotifiedChannels(notified);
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

    private String buildMessage(AlertRule rule, String cluster, Double value) {
        String op = switch (rule.getConditionOp()) {
            case "GTE" -> "≥";
            case "LT" -> "<";
            case "LTE" -> "≤";
            case "EQ" -> "=";
            default -> ">";
        };
        return String.format("集群 [%s] 指标 [%s] 当前值 %.2f %s 阈值 %.2f（规则：%s）",
                cluster, metricLabel(rule.getMetricType()), value, op, rule.getThreshold(), rule.getRuleName());
    }

    private String metricLabel(String type) {
        return switch (type) {
            case "CONSUMER_LAG_TOTAL" -> "消费者组总积压";
            case "UNDER_REPLICATED_PARTITIONS" -> "副本不足分区数";
            case "OFFLINE_PARTITIONS" -> "离线分区数";
            case "REBALANCE_ACTIVE" -> "重平衡活跃";
            case "DISK_USAGE" -> "节点在线占比";
            case "PERF_LATENCY_AVG" -> "平均请求延迟(ms)";
            case "BROKER_OFFLINE_COUNT" -> "离线Broker数";
            case "ONLINE_RATIO" -> "Broker在线率(%)";
            default -> type;
        };
    }
}
