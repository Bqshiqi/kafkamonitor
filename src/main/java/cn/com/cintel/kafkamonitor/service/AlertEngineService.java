package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import cn.com.cintel.kafkamonitor.entity.AlertRule;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.metrics.MetricsSnapshotStore;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.AlertNotificationConfigRepository;
import cn.com.cintel.kafkamonitor.repository.AlertRuleRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.service.alert.AlertEvaluator;
import cn.com.cintel.kafkamonitor.service.alert.AlertEventLifecycle;
import cn.com.cintel.kafkamonitor.service.alert.AlertMetricCatalog;
import cn.com.cintel.kafkamonitor.service.alert.AlertRoundCoordinator;
import cn.com.cintel.kafkamonitor.service.alert.AlertTargetKey;
import cn.com.cintel.kafkamonitor.service.alert.NotificationPort;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatSource;
import cn.com.cintel.kafkamonitor.service.consumption.DeclineHit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.clusterKey;

/**
 * 告警引擎：定时评估启用的告警规则，命中后生成告警事件并通过配置渠道发送通知。
 *
 * <p>本类退为<b>仓储/通知 IO shell</b>：取数、落库、通知派发与内存状态持久化留在此处，
 * 轮次编排（含条件比较/持续时长/静默/冷却/抑制/dispatch 决策）交给纯
 * {@link AlertRoundCoordinator}（其内部复用无状态的 {@link AlertEvaluator}）。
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
    static final long RENOTIFY_COOLDOWN_MIN = 30L;

    /** 单规则单集群单轮最多产生的聚合事件数，避免骤降类指标大面积命中造成风暴 */
    private static final int MAX_TARGETS_PER_RULE = 20;

    /** 消费量骤降检测：基线窗口（小时） */
    private static final int DROP_BASELINE_HOURS = 6;

    /** 消费量骤降检测：最小基线量（条/小时），低于该值不判定 */
    private static final long DROP_MIN_BASELINE = 100L;

    private final AlertRuleRepository alertRuleRepository;
    private final AlertEventRepository alertEventRepository;
    private final AlertNotificationConfigRepository notificationConfigRepository;
    private final MetricsSnapshotStore metricsSnapshotStore;
    private final BrokerNodeRepository brokerNodeRepository;
    private final KafkaClusterRepository kafkaClusterRepository;
    private final NotificationPort notificationPort;
    private final ConsumptionStatSource consumptionStatSource;
    private final Clock clock;

    /** 无状态评估器：状态一律由调用方以 typed 前态传入（骤降 HIT 过滤复用其契约）。 */
    private final AlertEvaluator evaluator = new AlertEvaluator();

    /** 纯轮次 Coordinator：本类仅保留仓储读取、落库与通知派发 IO。 */
    private final AlertRoundCoordinator coordinator = new AlertRoundCoordinator();

    /** 规则命中（持续中）的起始时间，key = ruleId:cluster:topic:group */
    private final Map<String, LocalDateTime> breachStart = new ConcurrentHashMap<>();

    @Autowired
    public AlertEngineService(AlertRuleRepository alertRuleRepository,
                              AlertEventRepository alertEventRepository,
                              AlertNotificationConfigRepository notificationConfigRepository,
                              MetricsSnapshotStore metricsSnapshotStore,
                              BrokerNodeRepository brokerNodeRepository,
                              KafkaClusterRepository kafkaClusterRepository,
                              NotificationPort notificationPort,
                              ConsumptionStatSource consumptionStatSource) {
        this(alertRuleRepository, alertEventRepository, notificationConfigRepository,
                metricsSnapshotStore, brokerNodeRepository, kafkaClusterRepository,
                notificationPort, consumptionStatSource, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock，使持续时长与冷却可断言（不连 DB/Kafka/通知）。 */
    public AlertEngineService(AlertRuleRepository alertRuleRepository,
                              AlertEventRepository alertEventRepository,
                              AlertNotificationConfigRepository notificationConfigRepository,
                              MetricsSnapshotStore metricsSnapshotStore,
                              BrokerNodeRepository brokerNodeRepository,
                              KafkaClusterRepository kafkaClusterRepository,
                              NotificationPort notificationPort,
                              ConsumptionStatSource consumptionStatSource,
                              Clock clock) {
        this.alertRuleRepository = alertRuleRepository;
        this.alertEventRepository = alertEventRepository;
        this.notificationConfigRepository = notificationConfigRepository;
        this.metricsSnapshotStore = metricsSnapshotStore;
        this.brokerNodeRepository = brokerNodeRepository;
        this.kafkaClusterRepository = kafkaClusterRepository;
        this.notificationPort = notificationPort;
        this.consumptionStatSource = consumptionStatSource;
        this.clock = clock;
    }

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
                    AlertEventLifecycle.retentionCutoff(LocalDateTime.now(clock)));
            if (deleted > 0) {
                log.info("清理已恢复告警事件 {} 条（保留 {} 天）", deleted,
                        AlertEventLifecycle.RESOLVED_RETENTION_DAYS);
            }
        } catch (Exception e) {
            log.warn("清理已恢复告警事件失败: {}", e.getMessage());
        }
    }

    @Scheduled(fixedDelay = 60000, initialDelay = 25000)
    public void evaluate() {
        List<AlertRule> rules = alertRuleRepository.findByEnabledTrue();
        if (rules.isEmpty()) return;
        LocalDateTime now = LocalDateTime.now(clock);
        // 渠道串每轮解码一次，启用渠道查询每轮复用一次
        List<AlertRoundCoordinator.RuleSpec> specs = new ArrayList<>(rules.size());
        for (AlertRule rule : rules) {
            specs.add(toSpec(rule));
        }
        List<AlertNotificationConfig> enabledChannels = notificationConfigRepository.findByEnabledTrue();
        // 存在处于 FIRING 的「根源规则」的集群：其下其它规则只记录不通知
        Set<String> suppressedClusters = resolveSuppressedClusters(specs);
        for (int i = 0; i < rules.size(); i++) {
            AlertRule rule = rules.get(i);
            // 静默（维护窗口）内跳过评估：不产生新事件、不发通知、也不自动恢复
            if (AlertEventLifecycle.isSilenced(rule.getSilenceUntil(), now)) {
                String silencePrefix = AlertTargetKey.silencePrefix(String.valueOf(rule.getId()));
                breachStart.keySet().removeIf(k -> k.startsWith(silencePrefix));
                continue;
            }
            for (String cluster : resolveClusters(rule.getClusterScope())) {
                boolean suppress = !Boolean.TRUE.equals(rule.getSuppressRelated())
                        && suppressedClusters.contains(cluster);
                try {
                    evaluateRule(rule, specs.get(i), cluster, now, suppress, enabledChannels);
                } catch (Exception e) {
                    log.debug("评估规则 {} 集群 {} 失败: {}", rule.getRuleName(), cluster, e.getMessage());
                }
            }
        }
    }

    private static AlertRoundCoordinator.RuleSpec toSpec(AlertRule rule) {
        return new AlertRoundCoordinator.RuleSpec(rule.getId(), rule.getRuleName(), rule.getMetricType(),
                rule.getSeverity(), rule.getConditionOp(), rule.getThreshold(),
                rule.getForMinutes() == null ? 1 : rule.getForMinutes(),
                Boolean.TRUE.equals(rule.getSuppressRelated()),
                AlertRoundCoordinator.ChannelPlan.decode(rule.getChannelIds()));
    }

    /** 逐规则、逐集群评估，支持一条规则产生多个目标（消费骤降按 Topic/组） */
    private void evaluateRule(AlertRule rule, AlertRoundCoordinator.RuleSpec spec, String cluster,
                              LocalDateTime now, boolean suppressNotify,
                              List<AlertNotificationConfig> enabledChannels) {
        List<AlertRoundCoordinator.Target> targets = resolveTargets(rule, cluster);
        // 一次性读取本规则+集群的 FIRING 事件，既供冷却判定，也供恢复循环复用
        List<AlertEvent> firing = alertEventRepository
                .findByRuleIdAndClusterNameAndStatus(rule.getId(), cluster, AlertEventLifecycle.FIRING);
        Map<String, AlertEvent> firingByAgg = AlertRoundCoordinator.indexFiringByAgg(firing);

        AlertRoundCoordinator.RoundOutcome outcome = coordinator.planRound(
                spec, cluster, now, clock, targets, firingByAgg, breachStart, suppressNotify,
                RENOTIFY_COOLDOWN_MIN, enabledChannels);
        outcome.breachStartRemove().forEach(breachStart::remove);
        outcome.breachStartPut().forEach(breachStart::put);
        for (AlertRoundCoordinator.EventChange change : outcome.changes()) {
            if (change.dispatch()) {
                change.event().setNotifiedChannels(dispatch(change.event(), change.channels()));
            }
            alertEventRepository.save(change.event());
        }
    }

    /** 发送通知，返回已通知渠道名称（逗号分隔） */
    private String dispatch(AlertEvent event, List<AlertNotificationConfig> channels) {
        List<String> notified = new ArrayList<>();
        for (AlertNotificationConfig cfg : channels) {
            try {
                notificationPort.send(event, cfg);
                notified.add(cfg.getName());
            } catch (Exception e) {
                log.warn("通知发送失败(channel={}): {}", cfg.getName(), e.getMessage());
            }
        }
        return String.join(",", notified);
    }

    private List<String> resolveClusters(String scope) {
        if (scope == null || "ALL".equalsIgnoreCase(scope)) {
            return kafkaClusterRepository.findByEnabledTrue().stream().map(KafkaCluster::getClusterName).toList();
        }
        return List.of(scope);
    }

    /** 收集「根源规则」处于 FIRING 的集群 */
    private Set<String> resolveSuppressedClusters(List<AlertRoundCoordinator.RuleSpec> specs) {
        boolean hasSuppressor = specs.stream().anyMatch(AlertRoundCoordinator.RuleSpec::suppressRelated);
        if (!hasSuppressor) return Set.of();
        return AlertRoundCoordinator.resolveSuppressedClusters(specs,
                alertEventRepository.findByStatus(AlertEventLifecycle.FIRING));
    }

    /** 解析规则在本集群下的评估目标（普通指标单目标，消费骤降按 Topic/组多目标） */
    private List<AlertRoundCoordinator.Target> resolveTargets(AlertRule rule, String cluster) {
        if ("CONSUMPTION_DROP".equals(rule.getMetricType())) {
            return resolveDropTargets(rule, cluster);
        }
        Double value = resolveValue(cluster, rule.getMetricType());
        if (value == null) return List.of();
        return List.of(new AlertRoundCoordinator.Target(null, null, value, null));
    }

    /** 消费量骤降：从 typed 出口读命中项，仅 status==HIT 参与评估（修复误报） */
    private List<AlertRoundCoordinator.Target> resolveDropTargets(AlertRule rule, String cluster) {
        double thresholdRatio = Math.max(0.01, Math.min(rule.getThreshold() / 100.0, 1.0));
        List<DeclineHit> hits = consumptionStatSource.declineHits(
                cluster, null, null, DROP_BASELINE_HOURS, thresholdRatio, DROP_MIN_BASELINE);
        List<AlertRoundCoordinator.Target> targets = new ArrayList<>();
        for (DeclineHit hit : hits) {
            if (targets.size() >= MAX_TARGETS_PER_RULE) break;
            if (!evaluator.isHit(hit)) continue;
            targets.add(new AlertRoundCoordinator.Target(hit.topicName(), hit.groupId(), hit.dropPercent(), hit));
        }
        return targets;
    }

    /** 通用取数：按 catalog 数据源分支，SNAPSHOT 读 metricKey，BROKER 走节点仓储聚合。 */
    private Double resolveValue(String cluster, String metricType) {
        AlertMetricCatalog.DataSource source = AlertMetricCatalog.source(metricType);
        if (source == null) return null;
        return switch (source) {
            case SNAPSHOT -> metricsSnapshotStore.latestDoubleOrNull(
                    cluster, AlertMetricCatalog.metricKey(metricType), clusterKey());
            case BROKER -> resolveBrokerValue(cluster, AlertMetricCatalog.from(metricType));
        };
    }

    /** BROKER 数据源的两个聚合特例（typed enum 分派，非字符串 switch）。 */
    private Double resolveBrokerValue(String cluster, AlertMetricCatalog metric) {
        return switch (metric) {
            case BROKER_OFFLINE_COUNT -> brokerOfflineCount(cluster);
            case ONLINE_RATIO -> onlineRatio(cluster);
            default -> null;
        };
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

}
