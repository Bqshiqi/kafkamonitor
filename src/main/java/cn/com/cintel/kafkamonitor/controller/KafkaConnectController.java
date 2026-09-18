package cn.com.cintel.kafkamonitor.controller;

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

import java.util.HashMap;
import java.util.List;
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
    public Map<String, Object> listConnectClusters(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<ConnectCluster> clusters = connectClusterService.listByCluster(clusterName);
            response.put("success", true);
            response.put("data", clusters);
            response.put("count", clusters.size());
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 创建 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_CREATE", resourceType = "CONNECT")
    @PostMapping("/kafka/{clusterName}/connect-clusters")
    public ResponseEntity<Map<String, Object>> createConnectCluster(
            @PathVariable String clusterName,
            @RequestBody ConnectCluster connect) {
        Map<String, Object> response = new HashMap<>();
        try {
            connect.setClusterName(clusterName);
            ConnectCluster saved = connectClusterService.create(connect);
            response.put("success", true);
            response.put("data", saved);
            response.put("message", "Connect 实例创建成功");
            return ResponseEntity.ok(response);
        } catch (RuntimeException e) {
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(response);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /** 更新 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_UPDATE", resourceType = "CONNECT")
    @PutMapping("/connect-clusters/{id}")
    public ResponseEntity<Map<String, Object>> updateConnectCluster(
            @PathVariable Long id,
            @RequestBody Map<String, Object> updates) {
        Map<String, Object> response = new HashMap<>();
        try {
            ConnectCluster updated = connectClusterService.update(id, updates);
            response.put("success", true);
            response.put("data", updated);
            response.put("message", "Connect 实例更新成功");
            return ResponseEntity.ok(response);
        } catch (RuntimeException e) {
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(response);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /** 删除 Connect 实例 */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECT_CLUSTER_DELETE", resourceType = "CONNECT")
    @DeleteMapping("/connect-clusters/{id}")
    public ResponseEntity<Map<String, Object>> deleteConnectCluster(@PathVariable Long id) {
        Map<String, Object> response = new HashMap<>();
        try {
            connectClusterService.delete(id);
            response.put("success", true);
            response.put("message", "Connect 实例已删除");
            return ResponseEntity.ok(response);
        } catch (RuntimeException e) {
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(response);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    // ==================== Connector 管理（按 connectName 定位） ====================

    /** 测试 Connect 连接 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/test")
    public Map<String, Object> testConnection(
            @PathVariable String clusterName,
            @PathVariable String connectName) {
        return connectService.testConnection(clusterName, connectName);
    }

    /** 列出所有 Connector（含状态） */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connectors")
    public Map<String, Object> listConnectors(
            @PathVariable String clusterName,
            @PathVariable String connectName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<ConnectorInfo> connectors = connectService.listConnectors(clusterName, connectName);
            response.put("success", true);
            response.put("data", connectors);
            response.put("count", connectors.size());
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 获取单个 Connector 详情 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}")
    public Map<String, Object> getConnectorDetail(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        Map<String, Object> response = new HashMap<>();
        try {
            ConnectorInfo detail = connectService.getConnectorDetail(clusterName, connectName, name);
            response.put("success", true);
            response.put("data", detail);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 创建 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_CREATE", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors")
    public Map<String, Object> createConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @RequestBody Map<String, Object> config) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> result = connectService.createConnector(clusterName, connectName, config);
            response.put("success", true);
            response.put("data", result);
            response.put("message", "Connector 创建成功");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 更新 Connector 配置（完整覆盖式） */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_UPDATE", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/config")
    public Map<String, Object> updateConnectorConfig(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name,
            @RequestBody Map<String, Object> config) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> result = connectService.updateConnectorConfig(clusterName, connectName, name, config);
            response.put("success", true);
            response.put("data", result);
            response.put("message", "Connector 配置已更新");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 删除 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_DELETE", resourceType = "CONNECTOR")
    @DeleteMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}")
    public Map<String, Object> deleteConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        Map<String, Object> response = new HashMap<>();
        try {
            connectService.deleteConnector(clusterName, connectName, name);
            response.put("success", true);
            response.put("message", "Connector 已删除");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 暂停 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_PAUSE", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/pause")
    public Map<String, Object> pauseConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        Map<String, Object> response = new HashMap<>();
        try {
            connectService.pauseConnector(clusterName, connectName, name);
            response.put("success", true);
            response.put("message", "Connector 已暂停");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 恢复 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_RESUME", resourceType = "CONNECTOR")
    @PutMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/resume")
    public Map<String, Object> resumeConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        Map<String, Object> response = new HashMap<>();
        try {
            connectService.resumeConnector(clusterName, connectName, name);
            response.put("success", true);
            response.put("message", "Connector 已恢复");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 重启 Connector */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_RESTART", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/restart")
    public Map<String, Object> restartConnector(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name) {
        Map<String, Object> response = new HashMap<>();
        try {
            connectService.restartConnector(clusterName, connectName, name);
            response.put("success", true);
            response.put("message", "Connector 已重启");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 重启 Connector 内的 Task */
    @RequirePermission(PermCodes.CONNECT_MANAGE)
    @Audit(action = "CONNECTOR_TASK_RESTART", resourceType = "CONNECTOR")
    @PostMapping("/kafka/{clusterName}/connect/{connectName}/connectors/{name}/tasks/{taskId}/restart")
    public Map<String, Object> restartTask(
            @PathVariable String clusterName,
            @PathVariable String connectName,
            @PathVariable String name,
            @PathVariable int taskId) {
        Map<String, Object> response = new HashMap<>();
        try {
            connectService.restartTask(clusterName, connectName, name, taskId);
            response.put("success", true);
            response.put("message", "Task " + taskId + " 已重启");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /** 列出可用的 Connector 插件 */
    @GetMapping("/kafka/{clusterName}/connect/{connectName}/connector-plugins")
    public Map<String, Object> listConnectorPlugins(
            @PathVariable String clusterName,
            @PathVariable String connectName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<ConnectorPluginInfo> plugins = connectService.listConnectorPlugins(clusterName, connectName);
            response.put("success", true);
            response.put("data", plugins);
            response.put("count", plugins.size());
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
}
