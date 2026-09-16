package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.entity.TopicRecord;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.KafkaClusterManager;
import org.springframework.web.bind.annotation.*;

import java.util.*;

@RestController
@RequestMapping("/api/overview")
@CrossOrigin(origins = "*")
public class OverviewController {

    private final KafkaClusterRepository kafkaClusterRepository;
    private final BrokerNodeRepository brokerNodeRepository;
    private final MetricsSnapshotRepository metricsSnapshotRepository;
    private final AlertEventRepository alertEventRepository;
    private final TopicRecordRepository topicRecordRepository;
    private final KafkaClusterManager clusterManager;

    public OverviewController(KafkaClusterRepository kafkaClusterRepository,
                             BrokerNodeRepository brokerNodeRepository,
                             MetricsSnapshotRepository metricsSnapshotRepository,
                             AlertEventRepository alertEventRepository,
                             TopicRecordRepository topicRecordRepository,
                             KafkaClusterManager clusterManager) {
        this.kafkaClusterRepository = kafkaClusterRepository;
        this.brokerNodeRepository = brokerNodeRepository;
        this.metricsSnapshotRepository = metricsSnapshotRepository;
        this.alertEventRepository = alertEventRepository;
        this.topicRecordRepository = topicRecordRepository;
        this.clusterManager = clusterManager;
    }

    /**
     * 全局总览：返回所有启用集群的健康摘要
     */
    @GetMapping("/clusters")
    public Map<String, Object> overviewAll() {
        Map<String, Object> resp = new HashMap<>();
        try {
            List<Map<String, Object>> summaries = new ArrayList<>();
            for (KafkaCluster c : kafkaClusterRepository.findByEnabledTrue()) {
                String name = c.getClusterName();
                Map<String, Object> s = new LinkedHashMap<>();
                s.put("clusterName", name);

                List<BrokerNode> nodes = brokerNodeRepository.findByClusterName(name);
                long online = nodes.stream().filter(n -> "online".equals(n.getStatus())).count();
                s.put("brokerTotal", nodes.size());
                s.put("brokerOnline", online);
                s.put("brokerOffline", nodes.size() - online);

                try {
                    Map<String, Object> h = clusterManager.getClusterHealth(name);
                    if (Boolean.TRUE.equals(h.get("success"))) {
                        s.put("underReplicatedPartitions", h.get("underReplicatedPartitions"));
                        s.put("offlinePartitions", h.get("offlinePartitions"));
                        s.put("totalPartitions", h.get("totalPartitions"));
                        s.put("controllerId", h.get("controllerId"));
                    }
                } catch (Exception ignore) { /* 集群不可达时跳过健康指标 */ }

                MetricsSnapshot lagSnap = metricsSnapshotRepository
                        .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(name, "consumer_lag_total", "cluster");
                s.put("totalLag", lagSnap != null ? lagSnap.getMetricValue() : 0);

                long activeAlerts = alertEventRepository.findByClusterNameAndStatus(name, "FIRING").size();
                s.put("activeAlerts", activeAlerts);
                s.put("topicCount", topicRecordRepository.findByClusterName(name).size());

                String status = "healthy";
                Number offP = (Number) s.get("offlinePartitions");
                Number urP = (Number) s.get("underReplicatedPartitions");
                if (nodes.size() - online > 0 || (offP != null && offP.doubleValue() > 0)) {
                    status = "critical";
                } else if ((urP != null && urP.doubleValue() > 0) || activeAlerts > 0) {
                    status = "warning";
                }
                s.put("status", status);
                summaries.add(s);
            }
            resp.put("success", true);
            resp.put("data", summaries);
        } catch (Exception e) {
            resp.put("success", false);
            resp.put("error", e.getMessage());
        }
        return resp;
    }
}
