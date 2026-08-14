package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.ConnectorInfo;
import cn.com.cintel.kafkamonitor.dto.ConnectorPluginInfo;
import cn.com.cintel.kafkamonitor.dto.TaskInfo;
import cn.com.cintel.kafkamonitor.entity.ConnectCluster;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Kafka Connect 监控服务
 * 通过 Kafka Connect REST API (默认端口 8083) 管理 Connector
 * 通过 clusterName + connectName 组合定位（同一 Kafka 集群下允许同名 Connect）
 */
@Service
public class KafkaConnectService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConnectService.class);

    private final ConnectClusterService connectClusterService;
    private final KafkaClusterService clusterService;

    public KafkaConnectService(ConnectClusterService connectClusterService,
                               KafkaClusterService clusterService) {
        this.connectClusterService = connectClusterService;
        this.clusterService = clusterService;
    }

    /**
     * 根据 clusterName + connectName 组合解析 Connect REST 基础地址
     * 优先从 connect_cluster 表按 (cluster_name, connect_name) 组合查找
     * 兜底回退到 kafka_cluster 的 connectUrl（兼容旧配置）
     */
    private String resolveBaseUrl(String clusterName, String connectName) {
        // 1. 从 connect_cluster 表按组合查找
        Optional<ConnectCluster> connectOpt = connectClusterService.getByClusterAndName(clusterName, connectName);
        if (connectOpt.isPresent()) {
            return normalizeUrl(connectOpt.get().getConnectUrl());
        }

        // 2. 回退：connectName 可能是 Kafka 集群名（兼容旧单实例配置）
        Optional<KafkaCluster> clusterOpt = clusterService.getClusterByName(connectName);
        if (clusterOpt.isPresent() && clusterOpt.get().getConnectUrl() != null
                && !clusterOpt.get().getConnectUrl().isBlank()) {
            return normalizeUrl(clusterOpt.get().getConnectUrl());
        }

        throw new RuntimeException("未找到 Connect 实例: " + clusterName + "/" + connectName
                + "，请先在 Connect 页面添加实例");
    }

    private String normalizeUrl(String url) {
        String result = url;
        while (result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    private RestClient buildClient(String clusterName, String connectName) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(5000);
        factory.setReadTimeout(15000);
        return RestClient.builder()
                .requestFactory((ClientHttpRequestFactory) factory)
                .baseUrl(resolveBaseUrl(clusterName, connectName))
                .build();
    }

    /** 测试 Connect 连接 */
    public Map<String, Object> testConnection(String clusterName, String connectName) {
        Map<String, Object> result = new HashMap<>();
        String baseUrl = resolveBaseUrl(clusterName, connectName);
        try {
            var body = buildClient(clusterName, connectName).get()
                    .uri("/")
                    .retrieve()
                    .body(Map.class);
            result.put("success", true);
            result.put("url", baseUrl);
            result.put("version", body != null ? body.get("version") : null);
            result.put("commit", body != null ? body.get("commit") : null);
            result.put("kafka_cluster_id", body != null ? body.get("kafka_cluster_id") : null);
        } catch (Exception e) {
            result.put("success", false);
            result.put("url", baseUrl);
            result.put("error", e.getMessage());
        }
        return result;
    }

    /** 列出所有 Connector 名称 */
    @SuppressWarnings("unchecked")
    public List<String> listConnectorNames(String clusterName, String connectName) {
        var response = buildClient(clusterName, connectName).get()
                .uri("/connectors")
                .retrieve()
                .body(List.class);
        return response == null ? new ArrayList<>() : (List<String>) response;
    }

    /** 列出所有 Connector（含状态） */
    public List<ConnectorInfo> listConnectors(String clusterName, String connectName) {
        List<String> names = listConnectorNames(clusterName, connectName);
        List<ConnectorInfo> result = new ArrayList<>();
        for (String name : names) {
            try {
                result.add(getConnectorDetail(clusterName, connectName, name));
            } catch (Exception e) {
                log.warn("获取 Connector {} 详情失败: {}", name, e.getMessage());
            }
        }
        return result;
    }

    /** 获取单个 Connector 详情（config + 状态 + tasks） */
    @SuppressWarnings("unchecked")
    public ConnectorInfo getConnectorDetail(String clusterName, String connectName, String name) {
        RestClient client = buildClient(clusterName, connectName);

        Map<String, Object> configResp = client.get()
                .uri("/connectors/{name}", name)
                .retrieve()
                .body(Map.class);

        Map<String, Object> statusResp = client.get()
                .uri("/connectors/{name}/status", name)
                .retrieve()
                .body(Map.class);

        String type = configResp != null && configResp.get("type") != null
                ? String.valueOf(configResp.get("type")) : null;

        String state = null;
        String workerId = null;
        String trace = null;
        if (statusResp != null && statusResp.get("connector") != null) {
            Map<String, Object> connStatus = (Map<String, Object>) statusResp.get("connector");
            state = connStatus.get("state") != null ? String.valueOf(connStatus.get("state")) : null;
            workerId = connStatus.get("worker_id") != null ? String.valueOf(connStatus.get("worker_id")) : null;
            trace = connStatus.get("trace") != null ? String.valueOf(connStatus.get("trace")) : null;
        }

        List<TaskInfo> tasks = new ArrayList<>();
        if (statusResp != null && statusResp.get("tasks") instanceof List) {
            List<Map<String, Object>> taskList = (List<Map<String, Object>>) statusResp.get("tasks");
            for (Map<String, Object> t : taskList) {
                tasks.add(TaskInfo.builder()
                        .id(t.get("id") != null ? ((Number) t.get("id")).intValue() : 0)
                        .state(t.get("state") != null ? String.valueOf(t.get("state")) : null)
                        .workerId(t.get("worker_id") != null ? String.valueOf(t.get("worker_id")) : null)
                        .trace(t.get("trace") != null ? String.valueOf(t.get("trace")) : null)
                        .build());
            }
        }

        Map<String, String> config = null;
        if (configResp != null && configResp.get("config") instanceof Map) {
            config = ((Map<String, Object>) configResp.get("config")).entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, e -> String.valueOf(e.getValue())));
        }

        return ConnectorInfo.builder()
                .name(name)
                .type(type)
                .state(state)
                .workerId(workerId)
                .config(config)
                .tasks(tasks)
                .trace(trace)
                .build();
    }

    /** 创建 Connector */
    public Map<String, Object> createConnector(String clusterName, String connectName, Map<String, Object> config) {
        return buildClient(clusterName, connectName).post()
                .uri("/connectors")
                .body(config)
                .retrieve()
                .body(Map.class);
    }

    /** 更新 Connector 配置（完整覆盖式） */
    public Map<String, Object> updateConnectorConfig(String clusterName, String connectName, String name, Map<String, Object> config) {
        return buildClient(clusterName, connectName).put()
                .uri("/connectors/{name}/config", name)
                .body(config)
                .retrieve()
                .body(Map.class);
    }

    /** 删除 Connector */
    public void deleteConnector(String clusterName, String connectName, String name) {
        // Connect 框架要求所有请求（含无 body 的 DELETE）显式带 Content-Type
        buildClient(clusterName, connectName).delete()
                .uri("/connectors/{name}", name)
                .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                .retrieve()
                .toBodilessEntity();
    }

    /** 暂停 Connector */
    public void pauseConnector(String clusterName, String connectName, String name) {
        buildClient(clusterName, connectName).put()
                .uri("/connectors/{name}/pause", name)
                .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                .retrieve()
                .toBodilessEntity();
    }

    /** 恢复 Connector */
    public void resumeConnector(String clusterName, String connectName, String name) {
        buildClient(clusterName, connectName).put()
                .uri("/connectors/{name}/resume", name)
                .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                .retrieve()
                .toBodilessEntity();
    }

    /** 重启 Connector */
    public void restartConnector(String clusterName, String connectName, String name) {
        buildClient(clusterName, connectName).post()
                .uri("/connectors/{name}/restart", name)
                .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                .retrieve()
                .toBodilessEntity();
    }

    /** 重启 Connector 内的某个 Task */
    public void restartTask(String clusterName, String connectName, String name, int taskId) {
        buildClient(clusterName, connectName).post()
                .uri("/connectors/{name}/tasks/{taskId}/restart", name, taskId)
                .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                .retrieve()
                .toBodilessEntity();
    }

    /** 列出可用的 Connector 插件 */
    @SuppressWarnings("unchecked")
    public List<ConnectorPluginInfo> listConnectorPlugins(String clusterName, String connectName) {
        var response = buildClient(clusterName, connectName).get()
                .uri("/connector-plugins")
                .retrieve()
                .body(List.class);
        List<ConnectorPluginInfo> result = new ArrayList<>();
        if (response != null) {
            for (Object o : response) {
                Map<String, Object> m = (Map<String, Object>) o;
                result.add(ConnectorPluginInfo.builder()
                        .className(m.get("class") != null ? String.valueOf(m.get("class")) : null)
                        .type(m.get("type") != null ? String.valueOf(m.get("type")) : null)
                        .version(m.get("version") != null ? String.valueOf(m.get("version")) : null)
                        .build());
            }
        }
        return result;
    }
}