package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.ConnectClusterRepository;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.KafkaClusterManager;
import org.springframework.web.bind.annotation.*;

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
    private final MetricsSnapshotRepository metricsSnapshotRepository;
    private final AlertEventRepository alertEventRepository;
    private final TopicRecordRepository topicRecordRepository;
    private final ConnectClusterRepository connectClusterRepository;
    private final KafkaClusterManager clusterManager;

    public OverviewController(KafkaClusterRepository kafkaClusterRepository,
                             BrokerNodeRepository brokerNodeRepository,
                             MetricsSnapshotRepository metricsSnapshotRepository,
                             AlertEventRepository alertEventRepository,
                             TopicRecordRepository topicRecordRepository,
                             ConnectClusterRepository connectClusterRepository,
                             KafkaClusterManager clusterManager) {
        this.kafkaClusterRepository = kafkaClusterRepository;
        this.brokerNodeRepository = brokerNodeRepository;
        this.metricsSnapshotRepository = metricsSnapshotRepository;
        this.alertEventRepository = alertEventRepository;
        this.topicRecordRepository = topicRecordRepository;
        this.connectClusterRepository = connectClusterRepository;
        this.clusterManager = clusterManager;
    }

    /**
     * 当前集群健康摘要（单集群）
     */
    @GetMapping("/cluster/{clusterName}")
    public Map<String, Object> overviewOne(@PathVariable String clusterName) {
        Map<String, Object> resp = new HashMap<>();
        try {
            resp.put("success", true);
            resp.put("data", buildSummary(clusterName));
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }

    /**
     * 全部启用集群的健康摘要（保留给需要跨集群聚合的场景）
     */
    @GetMapping("/clusters")
    public Map<String, Object> overviewAll() {
        Map<String, Object> resp = new HashMap<>();
        try {
            List<Map<String, Object>> summaries = new ArrayList<>();
            for (KafkaCluster c : kafkaClusterRepository.findByEnabledTrue()) {
                summaries.add(buildSummary(c.getClusterName()));
            }
            resp.put("success", true);
            resp.put("data", summaries);
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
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
        s.put("underReplicatedPartitions", longMetric(name, "under_replicated_partitions"));
        s.put("offlinePartitions", longMetric(name, "offline_partitions"));
        s.put("totalPartitions", longMetric(name, "total_partitions"));
        s.put("totalReplicas", longMetric(name, "total_replicas"));
        s.put("inSyncReplicas", longMetric(name, "in_sync_replicas"));
        s.put("controllerId", intMetric(name, "controller_id"));
        // 集群 ID：缓存优先，未命中时按需查询一次（2 秒超时 + 失败冷却），避免重启后长时间不显示
        s.put("clusterId", clusterManager.getClusterId(name));

        MetricsSnapshot lagSnap = metricsSnapshotRepository
                .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(name, "consumer_lag_total", "cluster");
        s.put("totalLag", lagSnap != null ? lagSnap.getMetricValue() : 0);

        // 集群级生产/消费速率（条/分钟，最近一次采样）
        MetricsSnapshot produceSnap = metricsSnapshotRepository
                .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(name, "produce_rate_total", "cluster");
        MetricsSnapshot consumeSnap = metricsSnapshotRepository
                .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(name, "consume_rate_total", "cluster");
        s.put("produceRate", produceSnap != null ? produceSnap.getMetricValue() : 0);
        s.put("consumeRate", consumeSnap != null ? consumeSnap.getMetricValue() : 0);

        // Connect 实例数（count 查询，避免加载全部实体）
        try {
            s.put("connectInstanceCount", (int) connectClusterRepository.countByClusterName(name));
        } catch (Exception ignore) {
            s.put("connectInstanceCount", 0);
        }

        // 消费者组数量改用后台采集的指标快照，避免请求线程实时查询
        s.put("consumerGroupCount", intMetric(name, "consumer_group_count"));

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

    /** 读取某集群最近一次采集的集群级指标（metricKey 固定为 cluster），无数据返回 null */
    private Double latestClusterMetric(String clusterName, String metricType) {
        try {
            MetricsSnapshot snap = metricsSnapshotRepository
                    .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(
                            clusterName, metricType, "cluster");
            return snap != null ? snap.getMetricValue() : null;
        } catch (Exception e) {
            return null;
        }
    }

    /** 读取集群级指标并转 long（无数据返回 null） */
    private Long longMetric(String clusterName, String metricType) {
        Double v = latestClusterMetric(clusterName, metricType);
        return v != null ? v.longValue() : null;
    }

    /** 读取集群级指标并转 int（无数据返回 null） */
    private Integer intMetric(String clusterName, String metricType) {
        Double v = latestClusterMetric(clusterName, metricType);
        return v != null ? v.intValue() : null;
    }
}
