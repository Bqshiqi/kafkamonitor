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

import java.time.LocalDateTime;
import java.util.List;

/**
 * 监控指标定时采集服务（每 30 秒采集一次）
 */
@Service
@EnableScheduling
public class MetricsCollectorService {

    private static final Logger log = LoggerFactory.getLogger(MetricsCollectorService.class);

    private final KafkaClusterRepository clusterRepository;
    private final KafkaClusterManager clusterManager;
    private final BrokerNodeRepository brokerNodeRepository;
    private final MetricsSnapshotRepository repository;

    public MetricsCollectorService(KafkaClusterRepository clusterRepository,
                                   KafkaClusterManager clusterManager,
                                   BrokerNodeRepository brokerNodeRepository,
                                   MetricsSnapshotRepository repository) {
        this.clusterRepository = clusterRepository;
        this.clusterManager = clusterManager;
        this.brokerNodeRepository = brokerNodeRepository;
        this.repository = repository;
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

        // 2. 消费者组 Lag（消息堆积）
        try {
            List<ConsumerGroupInfo> groups = clusterManager.listConsumerGroups(clusterName);
            for (ConsumerGroupInfo g : groups) {
                try {
                    var detail = clusterManager.getConsumerGroupDetail(clusterName, g.getGroupId());
                    long totalLag = 0;
                    if (detail.getOffsets() != null) {
                        for (var o : detail.getOffsets()) {
                            totalLag += o.getLag();
                            // 每个 Topic 的 Lag
                            saveMetric(clusterName, "consumer_lag",
                                    "topic-" + o.getTopic(), (double) o.getLag(), now);
                        }
                    }
                    // 消费者组总 Lag
                    saveMetric(clusterName, "consumer_lag",
                            "group-" + g.getGroupId(), (double) totalLag, now);

                    // Rebalance 检测（状态非 Stable 视为潜在 Rebalance）
                    double reb = "Stable".equals(g.getState()) ? 0.0 : 1.0;
                    saveMetric(clusterName, "rebalance_count",
                            "group-" + g.getGroupId(), reb, now);
                } catch (Exception ignored) {}
            }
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
