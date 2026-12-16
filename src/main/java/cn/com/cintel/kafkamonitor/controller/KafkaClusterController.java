package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import cn.com.cintel.kafkamonitor.service.KafkaClusterService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Optional;

@RestController
@RequestMapping("/api/clusters")
@CrossOrigin(origins = "*")
public class KafkaClusterController {
    
    private final KafkaClusterService clusterService;
    private final KafkaAdminService adminService;
    
    public KafkaClusterController(KafkaClusterService clusterService, KafkaAdminService adminService) {
        this.clusterService = clusterService;
        this.adminService = adminService;
    }
    
    /**
     * 获取所有启用的集群（脱敏，供任意已登录用户做集群选择）。
     * <p>不返回 SASL / SSL 凭据，避免普通用户从下拉数据中拿到连接密码。
     */
    @GetMapping("/enabled")
    public ResponseEntity<Map<String, Object>> getAllEnabledClusters() {
        try {
            List<KafkaCluster> clusters = clusterService.getAllEnabledClusters();
            clusters.forEach(KafkaClusterController::maskSensitive);
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("data", clusters);
            response.put("count", clusters.size());
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }
    
    /**
     * 获取所有集群（包括禁用的，含连接凭据）——仅集群管理权限可见
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @GetMapping
    public ResponseEntity<Map<String, Object>> getAllClusters() {
        try {
            List<KafkaCluster> clusters = clusterService.getAllClusters();
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("data", clusters);
            response.put("count", clusters.size());
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }
    
    /**
     * 根据集群名称获取集群（含连接凭据）——仅集群管理权限可见
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @GetMapping("/name/{clusterName}")
    public ResponseEntity<Map<String, Object>> getClusterByName(@PathVariable String clusterName) {
        try {
            Optional<KafkaCluster> cluster = clusterService.getClusterByName(clusterName);
            Map<String, Object> response = new HashMap<>();
            if (cluster.isPresent()) {
                response.put("success", true);
                response.put("data", cluster.get());
            } else {
                response.put("success", false);
                response.put("error", "集群不存在: " + clusterName);
                return ResponseEntity.notFound().build();
            }
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }
    
    /**
     * 创建新集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_CREATE", resourceType = "CLUSTER")
    @PostMapping
    public ResponseEntity<Map<String, Object>> createCluster(@RequestBody KafkaCluster cluster) {
        try {
            KafkaCluster savedCluster = clusterService.createCluster(cluster);
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("data", savedCluster);
            response.put("message", "集群创建成功");
            return ResponseEntity.ok(response);
        } catch (RuntimeException e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(response);
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }
    
    /**
     * 更新集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_UPDATE", resourceType = "CLUSTER")
    @PutMapping("/{id}")
    public ResponseEntity<Map<String, Object>> updateCluster(
            @PathVariable Long id,
            @RequestBody Map<String, Object> updates) {
        try {
            String oldClusterName = clusterService.getClusterById(id)
                    .map(KafkaCluster::getClusterName)
                    .orElse(null);
            KafkaCluster updatedCluster = clusterService.updateCluster(id, updates);
            closeAdminClientSafely(oldClusterName);
            if (updatedCluster != null) {
                closeAdminClientSafely(updatedCluster.getClusterName());
            }
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("data", updatedCluster);
            response.put("message", "集群更新成功");
            return ResponseEntity.ok(response);
        } catch (RuntimeException e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(response);
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }
    
    /**
     * 删除集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_DELETE", resourceType = "CLUSTER")
    @DeleteMapping("/{id}")
    public ResponseEntity<Map<String, Object>> deleteCluster(@PathVariable Long id) {
        try {
            String clusterName = clusterService.getClusterById(id)
                    .map(KafkaCluster::getClusterName)
                    .orElse(null);
            clusterService.deleteCluster(id);
            closeAdminClientSafely(clusterName);
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("message", "集群删除成功");
            return ResponseEntity.ok(response);
        } catch (RuntimeException e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(response);
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }
    
    /**
     * 启用/禁用集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_TOGGLE", resourceType = "CLUSTER")
    @PatchMapping("/{id}/toggle")
    public ResponseEntity<Map<String, Object>> toggleClusterStatus(
            @PathVariable Long id,
            @RequestBody Map<String, Boolean> request) {
        try {
            Boolean enabled = request.get("enabled");
            if (enabled == null) {
                Map<String, Object> response = new HashMap<>();
                response.put("success", false);
                response.put("error", "请提供enabled参数");
                return ResponseEntity.badRequest().body(response);
            }
            
            KafkaCluster cluster = clusterService.toggleClusterStatus(id, enabled);
            closeAdminClientSafely(cluster != null ? cluster.getClusterName() : null);
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("data", cluster);
            response.put("message", enabled ? "集群已启用" : "集群已禁用");
            return ResponseEntity.ok(response);
        } catch (RuntimeException e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.badRequest().body(response);
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return ResponseEntity.internalServerError().body(response);
        }
    }

    private void closeAdminClientSafely(String clusterName) {
        if (clusterName == null || clusterName.trim().isEmpty()) {
            return;
        }
        try {
            adminService.closeAdminClient(clusterName);
        } catch (Exception ignored) {
        }
    }

    /** 清空 SASL / SSL 凭据，仅保留可用于展示与选择的非敏感字段 */
    private static void maskSensitive(KafkaCluster cluster) {
        cluster.setSaslJaasConfig(null);
        cluster.setSslTruststoreLocation(null);
        cluster.setSslTruststorePassword(null);
        cluster.setSslKeystoreLocation(null);
        cluster.setSslKeystorePassword(null);
        cluster.setSslKeyPassword(null);
    }
}
