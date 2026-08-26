package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 监控数据 WebSocket 实时推送服务
 * 每 15 秒采集一次启用集群的概览与 Lag 数据，推送到 /topic/monitor/{clusterName}
 */
@Service
@EnableScheduling
public class MonitorWebSocketService {

    private static final Logger log = LoggerFactory.getLogger(MonitorWebSocketService.class);

    private final SimpMessagingTemplate messagingTemplate;
    private final KafkaClusterRepository clusterRepository;
    private final KafkaClusterManager clusterManager;

    public MonitorWebSocketService(SimpMessagingTemplate messagingTemplate,
                                   KafkaClusterRepository clusterRepository,
                                   KafkaClusterManager clusterManager) {
        this.messagingTemplate = messagingTemplate;
        this.clusterRepository = clusterRepository;
        this.clusterManager = clusterManager;
    }

    @Scheduled(fixedDelay = 15000, initialDelay = 5000)
    public void pushMonitorData() {
        List<KafkaCluster> clusters = clusterRepository.findByEnabledTrue();
        for (KafkaCluster cluster : clusters) {
            try {
                Map<String, Object> overview = clusterManager.getMonitorOverview(cluster.getClusterName());
                List<Map<String, Object>> lag = clusterManager.getConsumerLagForChart(cluster.getClusterName());

                Map<String, Object> payload = new HashMap<>();
                payload.put("type", "monitor-snapshot");
                payload.put("timestamp", System.currentTimeMillis());
                payload.put("overview", overview);
                payload.put("consumerLag", lag);

                // 序列化为 JSON 字符串发送，避免 convertAndSend 重载歧义
                String json = new ObjectMapper().writeValueAsString(payload);
                messagingTemplate.convertAndSend(
                        "/topic/monitor/" + cluster.getClusterName(), json);
            } catch (Exception e) {
                log.debug("WebSocket 推送集群 {} 监控数据失败: {}", cluster.getClusterName(), e.getMessage());
            }
        }
    }
}
