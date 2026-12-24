package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.messaging.simp.user.SimpSession;
import org.springframework.messaging.simp.user.SimpSubscription;
import org.springframework.messaging.simp.user.SimpUser;
import org.springframework.messaging.simp.user.SimpUserRegistry;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 监控数据 WebSocket 实时推送服务。
 *
 * <p>推送周期与指标采集对齐（30 秒）：底层指标本来就是 30 秒采集一次，15 秒推送属于重复拉取。
 * 无会话订阅该集群频道时直接跳过，避免无人观看时仍持续压 Kafka AdminClient。
 */
@Service
@EnableScheduling
public class MonitorWebSocketService {

    private static final Logger log = LoggerFactory.getLogger(MonitorWebSocketService.class);

    /** 推送周期（毫秒），与 MetricsCollectorService 的采集周期保持一致 */
    private static final long PUSH_INTERVAL_MS = 30_000L;

    /**
     * JSON 序列化复用单例。
     *
     * <p>本项目未启用 Jackson 自动配置（上下文中没有 {@code ObjectMapper} bean），
     * 这里用静态单例替代原先每次推送都 {@code new ObjectMapper()} 的写法。
     */
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String DESTINATION_PREFIX = "/topic/monitor/";

    private final SimpMessagingTemplate messagingTemplate;
    private final KafkaClusterRepository clusterRepository;
    private final KafkaClusterManager clusterManager;
    private final SimpUserRegistry simpUserRegistry;

    public MonitorWebSocketService(SimpMessagingTemplate messagingTemplate,
                                   KafkaClusterRepository clusterRepository,
                                   KafkaClusterManager clusterManager,
                                   SimpUserRegistry simpUserRegistry) {
        this.messagingTemplate = messagingTemplate;
        this.clusterRepository = clusterRepository;
        this.clusterManager = clusterManager;
        this.simpUserRegistry = simpUserRegistry;
    }

    @Scheduled(fixedDelay = PUSH_INTERVAL_MS, initialDelay = 5000)
    public void pushMonitorData() {
        List<KafkaCluster> clusters = clusterRepository.findByEnabledTrue();
        ScheduledClusterScan.run(clusters, clusterName -> {
            // 无人订阅该集群频道时跳过：概览与 Lag 都会触发多次 AdminClient 往返
            if (!hasSubscribers(clusterName)) {
                return;
            }
            Map<String, Object> overview = clusterManager.getMonitorOverview(clusterName);
            List<Map<String, Object>> lag = clusterManager.getConsumerLagForChart(clusterName);

            Map<String, Object> payload = new HashMap<>();
            payload.put("type", "monitor-snapshot");
            payload.put("timestamp", System.currentTimeMillis());
            payload.put("overview", overview);
            payload.put("consumerLag", lag);

            // 序列化为 JSON 字符串发送，避免 convertAndSend 重载歧义
            // Consumer 签名不允许 checked exception，保留原异常 message 交给失败回调逐字记录
            String json;
            try {
                json = OBJECT_MAPPER.writeValueAsString(payload);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e.getMessage(), e);
            }
            messagingTemplate.convertAndSend(DESTINATION_PREFIX + clusterName, json);
        }, (clusterName, e) -> log.debug("WebSocket 推送集群 {} 监控数据失败: {}", clusterName, e.getMessage()));
    }

    /** 是否存在订阅了该集群监控频道的会话 */
    private boolean hasSubscribers(String clusterName) {
        String destination = DESTINATION_PREFIX + clusterName;
        try {
            for (SimpUser user : simpUserRegistry.getUsers()) {
                for (SimpSession session : user.getSessions()) {
                    for (SimpSubscription sub : session.getSubscriptions()) {
                        if (destination.equals(sub.getDestination())) {
                            return true;
                        }
                    }
                }
            }
            return false;
        } catch (Exception e) {
            // 订阅状态不可用时按「有订阅」处理，保证推送功能不中断
            log.debug("获取 WebSocket 订阅状态失败: {}", e.getMessage());
            return true;
        }
    }
}
