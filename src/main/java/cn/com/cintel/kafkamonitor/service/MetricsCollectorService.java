package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.BrokerInfo;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import cn.com.cintel.kafkamonitor.service.telemetry.HealthSample;
import cn.com.cintel.kafkamonitor.service.telemetry.OffsetRateCalculator;
import cn.com.cintel.kafkamonitor.service.telemetry.PerformanceSample;
import cn.com.cintel.kafkamonitor.service.telemetry.TelemetrySamplePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.*;

/**
 * 监控指标定时采集服务（每 30 秒采集一次）
 * 消息速率（生产/消费）每分钟采集一次
 */
@Service
@EnableScheduling
public class MetricsCollectorService {

    private static final Logger log = LoggerFactory.getLogger(MetricsCollectorService.class);

    private final KafkaClusterRepository clusterRepository;
    private final KafkaClusterManager clusterManager;
    private final TelemetrySamplePort telemetrySamplePort;
    private final MetricsSnapshotRepository repository;
    private final Clock clock;

    /**
     * 上一次 offset 快照缓存，用于计算消息速率（offset 差值法）
     * key: "topic:" + clusterName + ":" + name  -> 上次 log end offset 总和
     * key: "group:" + clusterName + ":" + name  -> 上次 committed offset 总和
     */
    private final Map<String, OffsetSnapshot> offsetCache = new ConcurrentHashMap<>();

    /** 指标保留期清理间隔（毫秒）：采集任务每 30 秒跑一次，清理按小时执行 */
    private static final long CLEANUP_INTERVAL_MS = 60 * 60 * 1000L;

    /** 上次清理过期指标的时间戳（毫秒） */
    private volatile long lastCleanupAt = 0L;

    /**
     * 保留 KCM 供节点 / 消费组 / 磁盘 / offset 等取数；健康的 typed 样本改走中性
     * {@link TelemetrySamplePort}，避免为了取健康样本而让 collector 依赖 facade。
     */
    @Autowired
    public MetricsCollectorService(KafkaClusterRepository clusterRepository,
                                   KafkaClusterManager clusterManager,
                                   TelemetrySamplePort telemetrySamplePort,
                                   MetricsSnapshotRepository repository) {
        this(clusterRepository, clusterManager, telemetrySamplePort, repository, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock 使速率归一化的时间窗可断言。 */
    public MetricsCollectorService(KafkaClusterRepository clusterRepository,
                                   KafkaClusterManager clusterManager,
                                   TelemetrySamplePort telemetrySamplePort,
                                   MetricsSnapshotRepository repository,
                                   Clock clock) {
        this.clusterRepository = clusterRepository;
        this.clusterManager = clusterManager;
        this.telemetrySamplePort = telemetrySamplePort;
        this.repository = repository;
        this.clock = clock;
    }

    /** offset 快照（上次的值 + 时间） */
    private static class OffsetSnapshot {
        final long value;
        final LocalDateTime time;
        OffsetSnapshot(long value, LocalDateTime time) {
            this.value = value;
            this.time = time;
        }
    }

    /** 每 30 秒采集一次 */
    @Scheduled(fixedDelay = 30000, initialDelay = 15000)
    public void collectMetrics() {
        List<KafkaCluster> clusters = clusterRepository.findByEnabledTrue();
        LocalDateTime now = LocalDateTime.now(clock);

        for (KafkaCluster cluster : clusters) {
            try {
                collectClusterMetrics(cluster.getClusterName(), now);
            } catch (Exception e) {
                log.debug("采集集群 {} 指标失败: {}", cluster.getClusterName(), e.getMessage());
            }
        }
        // 清理超过 24 小时的旧数据：按小时执行一次
        // 说明：原实现每 30 秒调用一次派生 delete，且无事务、异常被空 catch 吞掉，
        // 实际清理从未生效，metrics_snapshot 会无限增长，故此处改为批量 DELETE + 显式告警
        long nowMs = System.currentTimeMillis();
        if (nowMs - lastCleanupAt >= CLEANUP_INTERVAL_MS) {
            lastCleanupAt = nowMs;
            try {
                int deleted = repository.deleteByRecordedAtBefore(now.minusHours(24));
                if (deleted > 0) {
                    log.info("清理过期指标 {} 条（保留 24 小时）", deleted);
                }
            } catch (Exception e) {
                log.warn("清理过期指标失败: {}", e.getMessage());
            }
        }
    }

    private void collectClusterMetrics(String clusterName, LocalDateTime now) {
        // 1. 节点流量指标（bytes_in 近似用 online 状态表示活跃度）
        try {
            List<BrokerInfo> brokers = clusterManager.getBrokers(clusterName);
            long onlineCount = brokers.stream().filter(b -> "online".equals(b.getStatus())).count();
            for (BrokerInfo b : brokers) {
                // 在线=1，离线=0，作为活性指标
                saveMetric(clusterName, BROKER_ACTIVE, brokerKey(b.getId()),
                        "online".equals(b.getStatus()) ? 1.0 : 0.0, now);
            }
            saveMetric(clusterName, ONLINE_COUNT, clusterKey(), (double) onlineCount, now);
        } catch (Exception e) {
            log.debug("节点流量指标采集失败: {}", e.getMessage());
        }

        // 2. 消费者组 Lag（消息堆积）—— 使用批量查询，避免逐组往返拖慢集群
        try {
            List<ConsumerGroupInfo> groups = clusterManager.listConsumerGroupsWithOffsets(clusterName);
            double clusterTotalLag = 0;
            boolean anyRebalancing = false;
            for (ConsumerGroupInfo g : groups) {
                try {
                    long totalLag = 0;
                    if (g.getOffsets() != null) {
                        for (var o : g.getOffsets()) {
                            totalLag += o.getLag();
                            // 每个 Topic 的 Lag
                            saveMetric(clusterName, CONSUMER_LAG,
                                    topicKey(o.getTopic()), (double) o.getLag(), now);
                        }
                    }
                    // 消费者组总 Lag
                    saveMetric(clusterName, CONSUMER_LAG,
                            groupKey(g.getGroupId()), (double) totalLag, now);
                    clusterTotalLag += totalLag;

                    // Rebalance 检测（状态非 Stable 视为潜在 Rebalance）
                    double reb = "Stable".equals(g.getState()) ? 0.0 : 1.0;
                    saveMetric(clusterName, REBALANCE_COUNT,
                            groupKey(g.getGroupId()), reb, now);
                    if (reb > 0) anyRebalancing = true;
                } catch (Exception ignored) {}
            }
            // 集群级聚合指标（供告警规则与总览使用）
            saveMetric(clusterName, CONSUMER_LAG_TOTAL, clusterKey(), clusterTotalLag, now);
            saveMetric(clusterName, REBALANCE_ACTIVE, clusterKey(), anyRebalancing ? 1.0 : 0.0, now);
            saveMetric(clusterName, CONSUMER_GROUP_COUNT, clusterKey(), (double) groups.size(), now);
        } catch (Exception e) {
            log.debug("消费者组 Lag 采集失败: {}", e.getMessage());
        }

        // 3. 磁盘使用率（Kafka 日志目录真实使用率，取 Broker 最大值）
        // 注意：此处不可再用「在线 Broker 比例」冒充磁盘使用率，否则健康集群会恒为 100% 而被判失败
        try {
            Double disk = clusterManager.getDiskUsagePercent(clusterName);
            if (disk != null) {
                saveMetric(clusterName, DISK_USAGE, clusterKey(), disk, now);
            }
        } catch (Exception e) {
            log.debug("磁盘使用率采集失败: {}", e.getMessage());
        }

        // 4. 性能指标（读写速率 / 延迟 / IO 比例 / 连接数）——供性能监控页绘制趋势图
        try {
            collectPerformanceMetrics(clusterName, now);
        } catch (Exception e) {
            log.debug("性能指标采集失败: {}", e.getMessage());
        }
    }

    /**
     * 采集 AdminClient 内置性能指标并落库（读写速率、延迟、IO 比例、连接数）
     * 说明：io-ratio / io-wait-ratio 为 0~1 的比例值，此处按原值存储，前端展示时换算为百分比
     */
    private void collectPerformanceMetrics(String clusterName, LocalDateTime now) {
        PerformanceSample perf = telemetrySamplePort.readPerformanceSample(clusterName);
        if (perf == null || perf.isEmpty()) {
            return;
        }

        // 说明：incoming/outgoing-byte-rate 是 AdminClient 自身的 socket 流量（非消息吞吐），
        // 消息写入/读取速率改由 offset 差值统计的 produce_rate_total / consume_rate_total 提供
        savePerfMetric(clusterName, PERF_LATENCY_AVG, perf.getRequestLatencyAvg(), now);
        savePerfMetric(clusterName, PERF_LATENCY_MAX, perf.getRequestLatencyMax(), now);
        savePerfMetric(clusterName, PERF_IO_RATIO, perf.getIoRatio(), now);
        savePerfMetric(clusterName, PERF_IO_WAIT_RATIO, perf.getIoWaitRatio(), now);
        savePerfMetric(clusterName, PERF_CONN_COUNT, perf.getConnectionCount(), now);
        savePerfMetric(clusterName, PERF_CONN_RATE, perf.getConnectionCreationRate(), now);
    }

    /** 保持原「仅 Number 落库」语义：typed 字段为 null（非 Number / 缺键）时跳过。 */
    private void savePerfMetric(String clusterName, String type, Double value, LocalDateTime now) {
        if (value != null) {
            saveMetric(clusterName, type, clusterKey(), value, now);
        }
    }

    /**
     * 每分钟采集一次消息生产/消费速率（offset 差值法）
     * - Topic 每分钟生产条数：log end offset 总和增量
     * - 消费者组每分钟消费条数：committed offset 总和增量
     */
    @Scheduled(fixedDelay = 60000, initialDelay = 30000)
    public void collectMessageRate() {
        List<KafkaCluster> clusters = clusterRepository.findByEnabledTrue();
        LocalDateTime now = LocalDateTime.now(clock);

        for (KafkaCluster cluster : clusters) {
            String clusterName = cluster.getClusterName();
            try {
                collectTopicProduceRate(clusterName, now);
            } catch (Exception e) {
                log.debug("采集集群 {} Topic 生产速率失败: {}", clusterName, e.getMessage());
            }
            try {
                collectGroupConsumeRate(clusterName, now);
            } catch (Exception e) {
                log.debug("采集集群 {} 消费者组消费速率失败: {}", clusterName, e.getMessage());
            }
        }
    }

    /** 计算每个 Topic 每分钟生产条数，并汇总集群总生产速率 */
    private void collectTopicProduceRate(String clusterName, LocalDateTime now) {
        Map<String, Long> endOffsets = clusterManager.getTopicEndOffsets(clusterName);
        String keyPrefix = "topic:" + clusterName + ":";
        Set<String> alive = new HashSet<>();
        double totalRate = 0;
        for (Map.Entry<String, Long> entry : endOffsets.entrySet()) {
            String topic = entry.getKey();
            long currentOffset = entry.getValue();
            String cacheKey = keyPrefix + topic;
            alive.add(cacheKey);

            OffsetSnapshot prev = offsetCache.get(cacheKey);
            // 更新缓存
            offsetCache.put(cacheKey, new OffsetSnapshot(currentOffset, now));

            if (prev == null) {
                // 首次采集，无基线：previous 传 -1 作为哨兵，delta 归 0
                saveMetric(clusterName, TOPIC_MSG_RATE, topicKey(topic),
                        OffsetRateCalculator.delta(currentOffset, -1L), now);
                continue;
            }

            // delta 已内含 offset 回退（topic 删除重建、compact）归 0 的保护
            long delta = OffsetRateCalculator.delta(currentOffset, prev.value);
            double ratePerMin = OffsetRateCalculator.normalizeRate(delta, prev.time, now);
            saveMetric(clusterName, TOPIC_MSG_RATE, topicKey(topic), ratePerMin, now);
            totalRate += ratePerMin;
        }
        // 清理已删除/改名 Topic 的基线，避免 offsetCache 随运行时间无限增长
        // 采集失败时 endOffsets 为空，此时不做清理，防止把有效基线一次性清空
        if (!endOffsets.isEmpty()) {
            offsetCache.keySet().removeIf(k -> k.startsWith(keyPrefix) && !alive.contains(k));
        }
        // 汇总：集群总生产速率（条/分钟），供性能监控「消息写入速率」使用
        saveMetric(clusterName, PRODUCE_RATE_TOTAL, clusterKey(), totalRate, now);
    }

    /** 计算每个消费者组每分钟消费条数，并汇总集群总消费速率 */
    private void collectGroupConsumeRate(String clusterName, LocalDateTime now) {
        Map<String, Long> committedOffsets = clusterManager.getGroupCommittedOffsets(clusterName);
        String keyPrefix = "group:" + clusterName + ":";
        Set<String> alive = new HashSet<>();
        double totalRate = 0;
        for (Map.Entry<String, Long> entry : committedOffsets.entrySet()) {
            String groupId = entry.getKey();
            long currentOffset = entry.getValue();
            String cacheKey = keyPrefix + groupId;
            alive.add(cacheKey);

            OffsetSnapshot prev = offsetCache.get(cacheKey);
            offsetCache.put(cacheKey, new OffsetSnapshot(currentOffset, now));

            if (prev == null) {
                saveMetric(clusterName, GROUP_MSG_RATE, groupKey(groupId),
                        OffsetRateCalculator.delta(currentOffset, -1L), now);
                continue;
            }

            long delta = OffsetRateCalculator.delta(currentOffset, prev.value);
            double ratePerMin = OffsetRateCalculator.normalizeRate(delta, prev.time, now);
            saveMetric(clusterName, GROUP_MSG_RATE, groupKey(groupId), ratePerMin, now);
            totalRate += ratePerMin;
        }
        // 清理已删除/改名消费组的基线（采集失败时跳过，避免清空有效基线）
        if (!committedOffsets.isEmpty()) {
            offsetCache.keySet().removeIf(k -> k.startsWith(keyPrefix) && !alive.contains(k));
        }
        // 汇总：集群总消费速率（条/分钟），供性能监控「消息读取速率」使用
        saveMetric(clusterName, CONSUME_RATE_TOTAL, clusterKey(), totalRate, now);
    }

    /**
     * 每 5 分钟采集一次分区级健康指标（副本不足 / 离线分区 / ISR / 控制器），供告警与健康页使用。
     * 该指标涉及 describeTopics，开销较大，故低频采集。
     */
    @Scheduled(fixedDelay = 300000, initialDelay = 10000)
    public void collectClusterHealthMetrics() {
        List<KafkaCluster> clusters = clusterRepository.findByEnabledTrue();
        LocalDateTime now = LocalDateTime.now(clock);
        for (KafkaCluster cluster : clusters) {
            String clusterName = cluster.getClusterName();
            try {
                HealthSample health = telemetrySamplePort.readHealthSample(clusterName);
                if (health == null || health.isEmpty()) continue;
                saveMetric(clusterName, UNDER_REPLICATED_PARTITIONS, clusterKey(),
                        health.getUnderReplicatedPartitions(), now);
                saveMetric(clusterName, OFFLINE_PARTITIONS, clusterKey(),
                        health.getOfflinePartitions(), now);
                saveMetric(clusterName, TOTAL_PARTITIONS, clusterKey(),
                        health.getTotalPartitions(), now);
                double isr = health.getInSyncReplicas();
                double total = health.getTotalReplicas();
                double isrRatio = total > 0 ? Math.round(isr / total * 1000.0) / 10.0 : 100.0;
                saveMetric(clusterName, ISR_RATIO, clusterKey(), isrRatio, now);
                saveMetric(clusterName, CONTROLLER_ID, clusterKey(), health.getControllerId(), now);
                saveMetric(clusterName, TOTAL_REPLICAS, clusterKey(), health.getTotalReplicas(), now);
                saveMetric(clusterName, IN_SYNC_REPLICAS, clusterKey(), health.getInSyncReplicas(), now);
            } catch (Exception e) {
                log.debug("采集集群 {} 分区健康指标失败: {}", clusterName, e.getMessage());
            }
        }
    }

    private void saveMetric(String clusterName, String type, String key, double value, LocalDateTime time) {
        MetricsSnapshot snap = MetricsSnapshot.builder()
                .clusterName(clusterName)
                .metricType(type)
                .metricKey(key)
                .metricValue(value)
                .recordedAt(time)
                .build();
        repository.save(snap);
    }
}
