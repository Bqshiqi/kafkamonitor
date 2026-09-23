package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.BrokerInfo;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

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
    private final BrokerNodeRepository brokerNodeRepository;
    private final MetricsSnapshotRepository repository;

    /**
     * 上一次 offset 快照缓存，用于计算消息速率（offset 差值法）
     * key: "topic:" + clusterName + ":" + name  -> 上次 log end offset 总和
     * key: "group:" + clusterName + ":" + name  -> 上次 committed offset 总和
     */
    private final Map<String, OffsetSnapshot> offsetCache = new ConcurrentHashMap<>();

    public MetricsCollectorService(KafkaClusterRepository clusterRepository,
                                   KafkaClusterManager clusterManager,
                                   BrokerNodeRepository brokerNodeRepository,
                                   MetricsSnapshotRepository repository) {
        this.clusterRepository = clusterRepository;
        this.clusterManager = clusterManager;
        this.brokerNodeRepository = brokerNodeRepository;
        this.repository = repository;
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
        LocalDateTime now = LocalDateTime.now();

        for (KafkaCluster cluster : clusters) {
            try {
                collectClusterMetrics(cluster.getClusterName(), now);
            } catch (Exception e) {
                log.debug("采集集群 {} 指标失败: {}", cluster.getClusterName(), e.getMessage());
            }
        }
        // 清理超过 24 小时的旧数据
        try {
            repository.deleteByRecordedAtBefore(now.minusHours(24));
        } catch (Exception ignored) {}
    }

    private void collectClusterMetrics(String clusterName, LocalDateTime now) {
        // 1. 节点流量指标（bytes_in 近似用 online 状态表示活跃度）
        try {
            List<BrokerInfo> brokers = clusterManager.getBrokers(clusterName);
            long onlineCount = brokers.stream().filter(b -> "online".equals(b.getStatus())).count();
            for (BrokerInfo b : brokers) {
                // 在线=1，离线=0，作为活性指标
                saveMetric(clusterName, "broker_active", "broker-" + b.getId(),
                        "online".equals(b.getStatus()) ? 1.0 : 0.0, now);
            }
            saveMetric(clusterName, "online_count", "cluster", (double) onlineCount, now);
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
                            saveMetric(clusterName, "consumer_lag",
                                    "topic-" + o.getTopic(), (double) o.getLag(), now);
                        }
                    }
                    // 消费者组总 Lag
                    saveMetric(clusterName, "consumer_lag",
                            "group-" + g.getGroupId(), (double) totalLag, now);
                    clusterTotalLag += totalLag;

                    // Rebalance 检测（状态非 Stable 视为潜在 Rebalance）
                    double reb = "Stable".equals(g.getState()) ? 0.0 : 1.0;
                    saveMetric(clusterName, "rebalance_count",
                            "group-" + g.getGroupId(), reb, now);
                    if (reb > 0) anyRebalancing = true;
                } catch (Exception ignored) {}
            }
            // 集群级聚合指标（供告警规则与总览使用）
            saveMetric(clusterName, "consumer_lag_total", "cluster", clusterTotalLag, now);
            saveMetric(clusterName, "rebalance_active", "cluster", anyRebalancing ? 1.0 : 0.0, now);
            saveMetric(clusterName, "consumer_group_count", "cluster", (double) groups.size(), now);
        } catch (Exception e) {
            log.debug("消费者组 Lag 采集失败: {}", e.getMessage());
        }

        // 3. 磁盘使用率（从 broker_node 表估算活跃节点比例）
        try {
            List<BrokerNode> nodes = brokerNodeRepository.findByClusterName(clusterName);
            double total = nodes.size();
            double online = nodes.stream().filter(n -> "online".equals(n.getStatus())).count();
            if (total > 0) {
                saveMetric(clusterName, "disk_usage", "cluster",
                        Math.round(online / total * 100 * 10.0) / 10.0, now);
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
    @SuppressWarnings("unchecked")
    private void collectPerformanceMetrics(String clusterName, LocalDateTime now) {
        Map<String, Object> result = clusterManager.getPerformanceMetrics(clusterName);
        if (result == null || !Boolean.TRUE.equals(result.get("success"))) {
            return;
        }
        Object dataObj = result.get("data");
        if (!(dataObj instanceof Map)) {
            return;
        }
        Map<String, Object> perf = (Map<String, Object>) dataObj;

        // 说明：incoming/outgoing-byte-rate 是 AdminClient 自身的 socket 流量（非消息吞吐），
        // 消息写入/读取速率改由 offset 差值统计的 produce_rate_total / consume_rate_total 提供
        savePerfMetric(clusterName, "perf_latency_avg", perf.get("requestLatencyAvg"), now);
        savePerfMetric(clusterName, "perf_latency_max", perf.get("requestLatencyMax"), now);
        savePerfMetric(clusterName, "perf_io_ratio", perf.get("ioRatio"), now);
        savePerfMetric(clusterName, "perf_io_wait_ratio", perf.get("ioWaitRatio"), now);
        savePerfMetric(clusterName, "perf_conn_count", perf.get("connectionCount"), now);
        savePerfMetric(clusterName, "perf_conn_rate", perf.get("connectionCreationRate"), now);
    }

    private void savePerfMetric(String clusterName, String type, Object value, LocalDateTime now) {
        if (value instanceof Number) {
            saveMetric(clusterName, type, "cluster", ((Number) value).doubleValue(), now);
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
        LocalDateTime now = LocalDateTime.now();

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
        double totalRate = 0;
        for (Map.Entry<String, Long> entry : endOffsets.entrySet()) {
            String topic = entry.getKey();
            long currentOffset = entry.getValue();
            String cacheKey = "topic:" + clusterName + ":" + topic;

            OffsetSnapshot prev = offsetCache.get(cacheKey);
            // 更新缓存
            offsetCache.put(cacheKey, new OffsetSnapshot(currentOffset, now));

            if (prev == null) {
                // 首次采集，无基线，速率为 0
                saveMetric(clusterName, "topic_msg_rate", "topic-" + topic, 0.0, now);
                continue;
            }

            long delta = currentOffset - prev.value;
            double ratePerMin = normalizeRate(delta, prev.time, now);
            // 保护：offset 回退（如 topic 删除重建、compact）按 0 处理
            if (delta < 0) {
                ratePerMin = 0.0;
            }
            saveMetric(clusterName, "topic_msg_rate", "topic-" + topic, ratePerMin, now);
            totalRate += ratePerMin;
        }
        // 汇总：集群总生产速率（条/分钟），供性能监控「消息写入速率」使用
        saveMetric(clusterName, "produce_rate_total", "cluster", totalRate, now);
    }

    /** 计算每个消费者组每分钟消费条数，并汇总集群总消费速率 */
    private void collectGroupConsumeRate(String clusterName, LocalDateTime now) {
        Map<String, Long> committedOffsets = clusterManager.getGroupCommittedOffsets(clusterName);
        double totalRate = 0;
        for (Map.Entry<String, Long> entry : committedOffsets.entrySet()) {
            String groupId = entry.getKey();
            long currentOffset = entry.getValue();
            String cacheKey = "group:" + clusterName + ":" + groupId;

            OffsetSnapshot prev = offsetCache.get(cacheKey);
            offsetCache.put(cacheKey, new OffsetSnapshot(currentOffset, now));

            if (prev == null) {
                saveMetric(clusterName, "group_msg_rate", "group-" + groupId, 0.0, now);
                continue;
            }

            long delta = currentOffset - prev.value;
            double ratePerMin = normalizeRate(delta, prev.time, now);
            if (delta < 0) {
                ratePerMin = 0.0;
            }
            saveMetric(clusterName, "group_msg_rate", "group-" + groupId, ratePerMin, now);
            totalRate += ratePerMin;
        }
        // 汇总：集群总消费速率（条/分钟），供性能监控「消息读取速率」使用
        saveMetric(clusterName, "consume_rate_total", "cluster", totalRate, now);
    }

    /**
     * 每 5 分钟采集一次分区级健康指标（副本不足 / 离线分区 / ISR / 控制器），供告警与健康页使用。
     * 该指标涉及 describeTopics，开销较大，故低频采集。
     */
    @Scheduled(fixedDelay = 300000, initialDelay = 60000)
    public void collectClusterHealthMetrics() {
        List<KafkaCluster> clusters = clusterRepository.findByEnabledTrue();
        LocalDateTime now = LocalDateTime.now();
        for (KafkaCluster cluster : clusters) {
            String clusterName = cluster.getClusterName();
            try {
                Map<String, Object> health = clusterManager.getClusterHealth(clusterName);
                if (!Boolean.TRUE.equals(health.get("success"))) continue;
                saveMetric(clusterName, "under_replicated_partitions", "cluster",
                        ((Number) health.get("underReplicatedPartitions")).doubleValue(), now);
                saveMetric(clusterName, "offline_partitions", "cluster",
                        ((Number) health.get("offlinePartitions")).doubleValue(), now);
                saveMetric(clusterName, "total_partitions", "cluster",
                        ((Number) health.get("totalPartitions")).doubleValue(), now);
                double isr = ((Number) health.get("inSyncReplicas")).doubleValue();
                double total = ((Number) health.get("totalReplicas")).doubleValue();
                double isrRatio = total > 0 ? Math.round(isr / total * 1000.0) / 10.0 : 100.0;
                saveMetric(clusterName, "isr_ratio", "cluster", isrRatio, now);
                saveMetric(clusterName, "controller_id", "cluster",
                        ((Number) health.get("controllerId")).doubleValue(), now);
                saveMetric(clusterName, "total_replicas", "cluster",
                        ((Number) health.get("totalReplicas")).doubleValue(), now);
                saveMetric(clusterName, "in_sync_replicas", "cluster",
                        ((Number) health.get("inSyncReplicas")).doubleValue(), now);
            } catch (Exception e) {
                log.debug("采集集群 {} 分区健康指标失败: {}", clusterName, e.getMessage());
            }
        }
    }

    /**
     * 将 offset 差值归一化为"每分钟条数"
     * 考虑到定时任务可能延迟，按实际间隔换算
     */
    private double normalizeRate(long delta, LocalDateTime prevTime, LocalDateTime now) {
        if (delta <= 0) {
            return 0.0;
        }
        long seconds = Duration.between(prevTime, now).getSeconds();
        if (seconds <= 0) {
            seconds = 60;
        }
        return delta * 60.0 / seconds;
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
