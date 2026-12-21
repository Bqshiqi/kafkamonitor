package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.KafkaClusterService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/clusters")
@CrossOrigin(origins = "*")
public class KafkaClusterController {

    private final KafkaClusterService clusterService;

    public KafkaClusterController(KafkaClusterService clusterService) {
        this.clusterService = clusterService;
    }

    /**
     * 获取所有启用的集群（脱敏，供任意已登录用户做集群选择）。
     * <p>不返回 SASL / SSL 凭据，避免普通用户从下拉数据中拿到连接密码。
     */
    @GetMapping("/enabled")
    public ResponseEntity<ApiResult> getAllEnabledClusters() {
        try {
            List<KafkaCluster> clusters = clusterService.getAllEnabledClusters();
            List<KafkaCluster> masked = clusters == null
                    ? Collections.emptyList()
                    : clusters.stream()
                            .filter(Objects::nonNull)
                            .map(KafkaClusterController::copyWithoutCredentials)
                            .collect(Collectors.toList());
            return ResponseEntity.ok(ApiResult.ok(masked).with("count", masked.size()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /**
     * 获取所有集群（包括禁用的，含连接凭据）——仅集群管理权限可见
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @GetMapping
    public ResponseEntity<ApiResult> getAllClusters() {
        try {
            List<KafkaCluster> clusters = clusterService.getAllClusters();
            return ResponseEntity.ok(ApiResult.ok(clusters).with("count", clusters.size()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /**
     * 根据集群名称获取集群（含连接凭据）——仅集群管理权限可见
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @GetMapping("/name/{clusterName}")
    public ResponseEntity<ApiResult> getClusterByName(@PathVariable String clusterName) {
        try {
            Optional<KafkaCluster> cluster = clusterService.getClusterByName(clusterName);
            if (cluster.isPresent()) {
                return ResponseEntity.ok(ApiResult.ok(cluster.get()));
            }
            return ResponseEntity.notFound().build();
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /**
     * 创建新集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_CREATE", resourceType = "CLUSTER")
    @PostMapping
    public ResponseEntity<ApiResult> createCluster(@RequestBody KafkaCluster cluster) {
        try {
            KafkaCluster savedCluster = clusterService.createCluster(cluster);
            return ResponseEntity.ok(ApiResult.ok(savedCluster, "集群创建成功"));
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /**
     * 更新集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_UPDATE", resourceType = "CLUSTER")
    @PutMapping("/{id}")
    public ResponseEntity<ApiResult> updateCluster(
            @PathVariable Long id,
            @RequestBody Map<String, Object> updates) {
        try {
            KafkaCluster updatedCluster = clusterService.updateCluster(id, updates);
            return ResponseEntity.ok(ApiResult.ok(updatedCluster, "集群更新成功"));
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /**
     * 删除集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_DELETE", resourceType = "CLUSTER")
    @DeleteMapping("/{id}")
    public ResponseEntity<ApiResult> deleteCluster(@PathVariable Long id) {
        try {
            clusterService.deleteCluster(id);
            return ResponseEntity.ok(ApiResult.ok(null, "集群删除成功"));
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /**
     * 启用/禁用集群
     */
    @RequirePermission(PermCodes.CLUSTER_MANAGE)
    @Audit(action = "CLUSTER_TOGGLE", resourceType = "CLUSTER")
    @PatchMapping("/{id}/toggle")
    public ResponseEntity<ApiResult> toggleClusterStatus(
            @PathVariable Long id,
            @RequestBody Map<String, Boolean> request) {
        try {
            Boolean enabled = request.get("enabled");
            if (enabled == null) {
                return ResponseEntity.badRequest().body(ApiResult.fail("请提供enabled参数"));
            }

            KafkaCluster cluster = clusterService.toggleClusterStatus(id, enabled);
            return ResponseEntity.ok(ApiResult.ok(cluster, enabled ? "集群已启用" : "集群已禁用"));
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(ApiResult.fail(e.getMessage()));
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(ApiResult.fail(e.getMessage()));
        }
    }

    /** 构造非托管的脱敏副本，仅保留可用于展示与选择的非敏感字段，不携带 SASL / SSL 凭据 */
    private static KafkaCluster copyWithoutCredentials(KafkaCluster src) {
        return KafkaCluster.builder()
                .id(src.getId())
                .clusterName(src.getClusterName())
                .bootstrapServers(src.getBootstrapServers())
                .securityProtocol(src.getSecurityProtocol())
                .saslMechanism(src.getSaslMechanism())
                .enabled(src.getEnabled())
                .connectUrl(src.getConnectUrl())
                .remark(src.getRemark())
                .createTime(src.getCreateTime())
                .updateTime(src.getUpdateTime())
                .build();
    }
}
