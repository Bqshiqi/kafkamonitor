package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.metrics.MetricsSnapshotStore;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.ConnectClusterRepository;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.KafkaClusterManager;
import org.springframework.web.bind.annotation.*;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.*;

import java.util.*;

/**
 * 集群总览：以「进入的当前集群」为维度提供健康摘要。
 * 登录后先选择集群，页面不再展示其他集群的监控数据。
 */
@RestController
@RequestMapping("/api/overview")
@CrossOrigin(origins = "*")
public class OverviewController {

    private final KafkaClusterRepository kafkaClusterRepository;
    private final BrokerNodeRepository brokerNodeRepository;
    private final MetricsSnapshotStore metricsSnapshotStore;
    private final AlertEventRepository alertEventRepository;
    private final TopicRecordRepository topicRecordRepository;
    private final ConnectClusterRepository connectClusterRepository;
    private final KafkaClusterManager clusterManager;

    public OverviewController(KafkaClusterRepository kafkaClusterRepository,
                             BrokerNodeRepository brokerNodeRepository,
                             MetricsSnapshotStore metricsSnapshotStore,
                             AlertEventRepository alertEventRepository,
                             TopicRecordRepository topicRecordRepository,
                             ConnectClusterRepository connectClusterRepository,
                             KafkaClusterManager clusterManager) {
        this.kafkaClusterRepository = kafkaClusterRepository;
        this.brokerNodeRepository = brokerNodeRepository;
        this.metricsSnapshotStore = metricsSnapshotStore;
        this.alertEventRepository = alertEventRepository;
        this.topicRecordRepository = topicRecordRepository;
        this.connectClusterRepository = connectClusterRepository;
        this.clusterManager = clusterManager;
    }

    /**
     * 当前集群健康摘要（单集群）
     */
    @GetMapping("/cluster/{clusterName}")
    public ApiResult overviewOne(@PathVariable String clusterName) {
        try {
            return ApiResult.ok(buildSummary(clusterName));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /**
     * 全部启用集群的健康摘要（保留给需要跨集群聚合的场景）
     */
    @GetMapping("/clusters")
    public ApiResult overviewAll() {
        try {
            List<Map<String, Object>> summaries = new ArrayList<>();
            for (KafkaCluster c : kafkaClusterRepository.findByEnabledTrue()) {
                summaries.add(buildSummary(c.getClusterName()));
            }
            return ApiResult.ok(summaries);
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 汇总单个集群的健康指标 */
    private Map<String, Object> buildSummary(String name) {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("clusterName", name);

        List<BrokerNode> nodes = brokerNodeRepository.findByClusterName(name);
        long online = nodes.stream().filter(n -> "online".equals(n.getStatus())).count();
        s.put("brokerTotal", nodes.size());
        s.put("brokerOnline", online);
        s.put("brokerOffline", nodes.size() - online);

        // Rack 数（broker_node 表去重非空 rack）
        long rackCount = nodes.stream()
                .map(BrokerNode::getRack)
                .filter(r -> r != null && !r.isBlank())
                .distinct()
                .count();
        s.put("rackCount", rackCount);

        // 分区级健康指标改用后台采集的指标快照（每 5 分钟一次），
        // 避免在请求线程内做 describeTopics 等重操作导致页面卡顿。
        s.put("underReplicatedPartitions", metricsSnapshotStore.latestLong(name, UNDER_REPLICATED_PARTITIONS, clusterKey()));
        s.put("offlinePartitions", metricsSnapshotStore.latestLong(name, OFFLINE_PARTITIONS, clusterKey()));
        s.put("totalPartitions", metricsSnapshotStore.latestLong(name, TOTAL_PARTITIONS, clusterKey()));
        s.put("totalReplicas", metricsSnapshotStore.latestLong(name, TOTAL_REPLICAS, clusterKey()));
        s.put("inSyncReplicas", metricsSnapshotStore.latestLong(name, IN_SYNC_REPLICAS, clusterKey()));
        s.put("controllerId", metricsSnapshotStore.latestInt(name, CONTROLLER_ID, clusterKey()));
        // 集群 ID：缓存优先，未命中时按需查询一次（2 秒超时 + 失败冷却），避免重启后长时间不显示
        s.put("clusterId", clusterManager.getClusterId(name));

        s.put("totalLag", metricsSnapshotStore.latestDouble(name, CONSUMER_LAG_TOTAL, clusterKey()));

        // 集群级生产/消费速率（条/分钟，最近一次采样）
        s.put("produceRate", metricsSnapshotStore.latestDouble(name, PRODUCE_RATE_TOTAL, clusterKey()));
        s.put("consumeRate", metricsSnapshotStore.latestDouble(name, CONSUME_RATE_TOTAL, clusterKey()));

        // Connect 实例数（count 查询，避免加载全部实体）
        try {
            s.put("connectInstanceCount", (int) connectClusterRepository.countByClusterName(name));
        } catch (Exception ignore) {
            s.put("connectInstanceCount", 0);
        }

        // 消费者组数量改用后台采集的指标快照，避免请求线程实时查询
        s.put("consumerGroupCount", metricsSnapshotStore.latestInt(name, CONSUMER_GROUP_COUNT, clusterKey()));

        // 告警数与 Topic 数均使用 count 查询，避免把整表实体读进内存只为取 size
        long activeAlerts = alertEventRepository.countByClusterNameAndStatus(name, "FIRING");
        s.put("activeAlerts", activeAlerts);
        s.put("topicCount", topicRecordRepository.countByClusterName(name));

        String status = "healthy";
        Number offP = (Number) s.get("offlinePartitions");
        Number urP = (Number) s.get("underReplicatedPartitions");
        if (nodes.size() - online > 0 || (offP != null && offP.doubleValue() > 0)) {
            status = "critical";
        } else if ((urP != null && urP.doubleValue() > 0) || activeAlerts > 0) {
            status = "warning";
        }
        s.put("status", status);
        return s;
    }
}
