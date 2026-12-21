package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.dto.ConnectorInfo;
import cn.com.cintel.kafkamonitor.dto.ConnectorPluginInfo;
import cn.com.cintel.kafkamonitor.entity.ConnectCluster;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.ConnectClusterService;
import cn.com.cintel.kafkamonitor.service.KafkaConnectService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Kafka Connect 监控 REST API
 * 代理 Kafka Connect REST API (默认端口 8083)
 * 一个 Kafka 集群可关联多个 Connect 实例（connectName 定位）
 */
@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "*")
public class KafkaConnectController {

    private final KafkaConnectService connectService;
    private final ConnectClusterService connectClusterService;

    public KafkaConnectController(KafkaConnectService connectService,
                                  ConnectClusterService connectClusterService) {
        this.connectService = connectService;
        this.connectClusterService = connectClusterService;
    }

    // ==================== Connect 实例管理 ====================

    /** 按 Kafka 集群名称列出所有 Connect 实例 */
    @GetMapping("/kafka/{clusterName}/connect-clusters")
    public ApiResult listConnectClusters(@PathVariable String clusterName) {
        try {
            var clusters = connectClusterService.listByCluster(clusterName);
            return ApiResult.ok(clusters).with("count", clusters.size());
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 创建 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_CREATE", resourceType = "CONNECT")
    @PostMapping("/kafka/{clusterName}/connect-clusters")
    public ResponseEntity<ApiResult> createConnectCluster(
            @PathVariable String clusterName,
            @RequestBody ConnectCluster connect) {
        try {
            connect.setClusterName(clusterName);
            ConnectCluster saved = connectClusterService.create(connect);
            return ResponseEntity.ok(ApiResult.ok(saved, "Connect 实例创建成功"));
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /** 更新 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_UPDATE", resourceType = "CONNECT")
    @PutMapping("/connect-clusters/{id}")
    public ResponseEntity<ApiResult> updateConnectCluster(
            @PathVariable Long id,
            @RequestBody Map<String, Object> updates) {
        try {
            ConnectCluster updated = connectClusterService.update(id, updates);
            return ResponseEntity.ok(ApiResult.ok(updated, "Connect 实例更新成功"));
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /** 删除 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_DELETE", resourceType = "CONNECT")
    @DeleteMapping("/connect-clusters/{id}")
    public ResponseEntity<ApiResult> deleteConnectCluster(@PathVariable Long id) {
        try {
            connectClusterService.delete(id);
            return ResponseEntity.ok(ApiResult.ok(null, "Connect 实例已删除"));
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    // ==================== Connector 管理（按 connectName 定位） ====================

    /** 测试 Connect 连接 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/test")
    public ApiResult testConnection(
            @PathVariable String clusterName,
            @PathVariable String connectName) {
        // 服务层返回历史封套 Map，这里转换为 ApiResult 并保留 url/version/commit 等顶层字段
        Map<String, Object> result = connectService.testConnection(clusterName, connectName);
        boolean success = Boolean.TRUE.equals(result.get("success"));
        ApiResult apiResult = success
                ? ApiResult.ok()
                : ApiResult.fail(String.valueOf(result.get("error")));
        for (String key : new String[]{"url", "version", "commit", "kafka_cluster_id"}) {
            if (result.containsKey(key)) {
                apiResult = apiResult.with(key, result.get(key));
            }
        }
        return apiResult;
    }

    /** 列出所有 Connector（含状态） */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connectors")
    public ApiResult listConnectors(
            @PathVariable String clusterName,
            @PathVariable String connectName) {
        try {
            var connectors = connectService.listConnectors(clusterName, connectName);
            return ApiResult.ok(connectors).with("count", connectors.size());
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 获取单个 Connector 详情 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}")
    public ApiResult getConnectorDetail(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        try {
            return ApiResult.ok(connectService.getConnectorDetail(clusterName, connectName, name));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 创建 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_CREATE", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors")
    public ApiResult createConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @RequestBody Map<String, Object> config) {
        try {
            return ApiResult.ok(connectService.createConnector(clusterName, connectName, config), "Connector 创建成功");
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 更新 Connector 配置（完整覆盖式） */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_UPDATE", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/config")
    public ApiResult updateConnectorConfig(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name,
            @RequestBody Map<String, Object> config) {
        try {
            return ApiResult.ok(connectService.updateConnectorConfig(clusterName, connectName, name, config), "Connector 配置已更新");
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 删除 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_DELETE", resourceType = "CONNECTOR")
    @DeleteMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}")
    public ApiResult deleteConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        try {
            connectService.deleteConnector(clusterName, connectName, name);
            return ApiResult.ok(null, "Connector 已删除");
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 暂停 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_PAUSE", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/pause")
    public ApiResult pauseConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        try {
            connectService.pauseConnector(clusterName, connectName, name);
            return ApiResult.ok(null, "Connector 已暂停");
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 恢复 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_RESUME", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/resume")
    public ApiResult resumeConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        try {
            connectService.resumeConnector(clusterName, connectName, name);
            return ApiResult.ok(null, "Connector 已恢复");
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 重启 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_RESTART", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/restart")
    public ApiResult restartConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        try {
            connectService.restartConnector(clusterName, connectName, name);
            return ApiResult.ok(null, "Connector 已重启");
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 重启 Connector 内的 Task */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_TASK_RESTART", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/tasks/{taskId}/restart")
    public ApiResult restartTask(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name,
            @PathVariable int taskId) {
        try {
            connectService.restartTask(clusterName, connectName, name, taskId);
            return ApiResult.ok(null, "Task " + taskId + " 已重启");
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 列出可用的 Connector 插件 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connector-plugins")
    public ApiResult listConnectorPlugins(
            @PathVariable String clusterName,
            @PathVariable String connectName) {
        try {
            var plugins = connectService.listConnectorPlugins(clusterName, connectName);
            return ApiResult.ok(plugins).with("count", plugins.size());
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }
}
