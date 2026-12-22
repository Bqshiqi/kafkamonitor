package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.common.ApiResultAdapter;
import cn.com.cintel.kafkamonitor.dto.ConnectTestResult;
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
    public ApiResult listConnectClusters(@PathVariable String clusterName) throws Exception {
        var clusters = connectClusterService.listByCluster(clusterName);
        return ApiResultAdapter.ok(clusters).withCount(clusters.size()).build();
    }

    /** 创建 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_CREATE", resourceType = "CONNECT")
    @PostMapping("/kafka/{clusterName}/connect-clusters")
    public ResponseEntity<ApiResult> createConnectCluster(
            @PathVariable String clusterName,
            @RequestBody ConnectCluster connect) throws Exception {
        ConnectCluster saved = connectService.createConnectCluster(clusterName, connect);
        return ResponseEntity.ok(ApiResult.ok(saved, "Connect 实例创建成功"));
    }

    /** 更新 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_UPDATE", resourceType = "CONNECT")
    @PutMapping("/connect-clusters/{id}")
    public ResponseEntity<ApiResult> updateConnectCluster(
            @PathVariable Long id,
            @RequestBody Map<String, Object> updates) throws Exception {
        ConnectCluster updated = connectService.updateConnectCluster(id, updates);
        return ResponseEntity.ok(ApiResult.ok(updated, "Connect 实例更新成功"));
    }

    /** 删除 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_DELETE", resourceType = "CONNECT")
    @DeleteMapping("/connect-clusters/{id}")
    public ResponseEntity<ApiResult> deleteConnectCluster(@PathVariable Long id) throws Exception {
        connectService.deleteConnectCluster(id);
        return ResponseEntity.ok(ApiResult.ok(null, "Connect 实例已删除"));
    }

    // ==================== Connector 管理（按 connectName 定位） ====================

    /** 测试 Connect 连接 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/test")
    public ApiResult testConnection(
            @PathVariable String clusterName,
            @PathVariable String connectName) throws Exception {
        // typed 结果平铺为历史顶层字段；data 保持为 null，字段名与取值不变。
        // 原 Map 仅在 success 时含 version/commit/kafka_cluster_id 键，失败时只有 url，
        // 这里保持同样的键集合，避免失败响应凭空多出 null 顶层键。
        ConnectTestResult result = connectService.testConnection(clusterName, connectName);
        ApiResultAdapter adapter = ApiResultAdapter.of(result.isSuccess()
                        ? ApiResult.ok()
                        : ApiResult.fail(result.getError()))
                .withUrl(result.getUrl());
        if (result.isSuccess()) {
            adapter.withVersion(result.getVersion())
                    .withCommit(result.getCommit())
                    .withKafkaClusterId(result.getKafkaClusterId());
        }
        return adapter.build();
    }

    /** 列出所有 Connector（含状态） */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connectors")
    public ApiResult listConnectors(
            @PathVariable String clusterName,
            @PathVariable String connectName) throws Exception {
        var connectors = connectService.listConnectors(clusterName, connectName);
        return ApiResultAdapter.ok(connectors).withCount(connectors.size()).build();
    }

    /** 获取单个 Connector 详情 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}")
    public ApiResult getConnectorDetail(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) throws Exception {
        return ApiResult.ok(connectService.getConnectorDetail(clusterName, connectName, name));
    }

    /** 创建 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_CREATE", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors")
    public ApiResult createConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @RequestBody Map<String, Object> config) throws Exception {
        return ApiResult.ok(connectService.createConnector(clusterName, connectName, config), "Connector 创建成功");
    }

    /** 更新 Connector 配置（完整覆盖式） */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_UPDATE", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/config")
    public ApiResult updateConnectorConfig(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name,
            @RequestBody Map<String, Object> config) throws Exception {
        return ApiResult.ok(connectService.updateConnectorConfig(clusterName, connectName, name, config), "Connector 配置已更新");
    }

    /** 删除 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_DELETE", resourceType = "CONNECTOR")
    @DeleteMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}")
    public ApiResult deleteConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) throws Exception {
        connectService.deleteConnector(clusterName, connectName, name);
        return ApiResult.ok(null, "Connector 已删除");
    }

    /** 暂停 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_PAUSE", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/pause")
    public ApiResult pauseConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) throws Exception {
        connectService.pauseConnector(clusterName, connectName, name);
        return ApiResult.ok(null, "Connector 已暂停");
    }

    /** 恢复 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_RESUME", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/resume")
    public ApiResult resumeConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) throws Exception {
        connectService.resumeConnector(clusterName, connectName, name);
        return ApiResult.ok(null, "Connector 已恢复");
    }

    /** 重启 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_RESTART", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/restart")
    public ApiResult restartConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) throws Exception {
        connectService.restartConnector(clusterName, connectName, name);
        return ApiResult.ok(null, "Connector 已重启");
    }

    /** 重启 Connector 内的 Task */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_TASK_RESTART", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/tasks/{taskId}/restart")
    public ApiResult restartTask(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name,
            @PathVariable int taskId) throws Exception {
        connectService.restartTask(clusterName, connectName, name, taskId);
        return ApiResult.ok(null, "Task " + taskId + " 已重启");
    }

    /** 列出可用的 Connector 插件 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connector-plugins")
    public ApiResult listConnectorPlugins(
            @PathVariable String clusterName,
            @PathVariable String connectName) throws Exception {
        var plugins = connectService.listConnectorPlugins(clusterName, connectName);
        return ApiResultAdapter.ok(plugins).withCount(plugins.size()).build();
    }
}
