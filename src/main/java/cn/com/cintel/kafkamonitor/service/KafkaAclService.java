package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.config.ClusterConnectionConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Kafka ACL 管理。
 * <p>基于 Admin 的 describeAcls / createAcls / deleteAcls，支持按
 * Principal / Host / 资源类型 / 资源名 / 操作 / 权限类型组合过滤。
 * <p>集群级资源（{@link ResourceType#CLUSTER}）的资源名固定为 {@code kafka-cluster}，
 * 前端未填写时此处自动补齐。
 */
@Service
public class KafkaAclService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAclService.class);

    /** 集群级 ACL 的资源名固定值 */
    private static final String CLUSTER_RESOURCE_NAME = "kafka-cluster";

    private final KafkaAdminService adminService;

    public KafkaAclService(KafkaAdminService adminService) {
        this.adminService = adminService;
    }

    /**
     * 查询 ACL。所有条件为空时等价于 ANY（返回全部 ACL，按 Kafka 服务端实际配置为准）。
     */
    public List<Map<String, Object>> describeAcls(String clusterName, String principal, String host,
                                                  String resourceType, String resourceName, String patternType,
                                                  String operation, String permissionType) throws Exception {
        Admin adminClient = adminService.getAdminClient(clusterName);
        AclBindingFilter filter = buildFilter(principal, host, resourceType, resourceName,
                patternType, operation, permissionType, true);

        Collection<AclBinding> bindings;
        try {
            bindings = adminClient.describeAcls(filter).values().get(ClusterConnectionConfig.ADMIN_API_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw friendly(e);
        }

        List<Map<String, Object>> result = new ArrayList<>();
        for (AclBinding binding : bindings) {
            result.add(toMap(binding));
        }
        result.sort(Comparator
                .comparing((Map<String, Object> m) -> String.valueOf(m.get("resourceType")))
                .thenComparing(m -> String.valueOf(m.get("resourceName")))
                .thenComparing(m -> String.valueOf(m.get("principal")))
                .thenComparing(m -> String.valueOf(m.get("operation"))));
        return result;
    }

    /**
     * 新增一条 ACL（不支持批量，重复添加会抛 Kafka 的 InvalidRequestException）。
     */
    public void createAcl(String clusterName, Map<String, Object> body) throws Exception {
        String resourceTypeStr = str(body.get("resourceType"));
        String resourceName = str(body.get("resourceName"));
        String patternTypeStr = str(body.get("patternType"));
        String principal = str(body.get("principal"));
        String host = str(body.get("host"));
        String operationStr = str(body.get("operation"));
        String permissionTypeStr = str(body.get("permissionType"));

        ResourceType resourceType = parseResourceType(resourceTypeStr, false);
        if (resourceType == ResourceType.ANY || resourceType == ResourceType.UNKNOWN) {
            throw new IllegalArgumentException("请选择具体的资源类型（不支持 ANY / UNKNOWN）");
        }

        if (resourceName == null) {
            if (resourceType == ResourceType.CLUSTER) {
                resourceName = CLUSTER_RESOURCE_NAME;
            } else {
                throw new IllegalArgumentException("资源名不能为空");
            }
        }

        PatternType patternType = parsePatternType(patternTypeStr, false);
        if (patternType != PatternType.LITERAL && patternType != PatternType.PREFIXED) {
            throw new IllegalArgumentException("匹配模式只支持 LITERAL / PREFIXED");
        }

        if (principal == null) {
            throw new IllegalArgumentException("Principal 不能为空（如 User:alice）");
        }
        // 未写前缀时按 Kafka 约定补 "User:"
        if (!principal.contains(":")) {
            principal = "User:" + principal;
        }

        AclOperation operation = parseOperation(operationStr, false);
        if (operation == AclOperation.ANY || operation == AclOperation.UNKNOWN) {
            throw new IllegalArgumentException("请选择具体的操作类型（不支持 ANY / UNKNOWN）");
        }

        AclPermissionType permissionType = parsePermissionType(permissionTypeStr, false);
        if (permissionType != AclPermissionType.ALLOW && permissionType != AclPermissionType.DENY) {
            throw new IllegalArgumentException("权限类型只支持 ALLOW / DENY");
        }

        AclBinding binding = new AclBinding(
                new ResourcePattern(resourceType, resourceName, patternType),
                new AccessControlEntry(principal, host == null ? "*" : host, operation, permissionType));

        try {
            adminService.getAdminClient(clusterName).createAcls(List.of(binding))
                    .all().get(ClusterConnectionConfig.ADMIN_API_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw friendly(e);
        }
        log.info("新增 ACL: cluster={} {} {} {} {} {}", clusterName, resourceType, resourceName,
                principal, operation, permissionType);
    }

    /**
     * 删除匹配条件的 ACL，返回实际删除的条数（条件为空等同于 ANY，务必由调用方二次确认）。
     */
    public int deleteAcls(String clusterName, String principal, String host,
                          String resourceType, String resourceName, String patternType,
                          String operation, String permissionType) throws Exception {
        AclBindingFilter filter = buildFilter(principal, host, resourceType, resourceName,
                patternType, operation, permissionType, true);

        // all() 返回「实际被删除的 ACL 集合」（单条失败会在此抛出）
        Collection<AclBinding> deletedBindings;
        try {
            deletedBindings = adminService.getAdminClient(clusterName)
                    .deleteAcls(List.of(filter)).all().get(ClusterConnectionConfig.ADMIN_API_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw friendly(e);
        }

        int deleted = deletedBindings == null ? 0 : deletedBindings.size();
        log.info("删除 ACL: cluster={} 匹配 {} 条", clusterName, deleted);
        return deleted;
    }

    // ==================== 内部工具 ====================

    private AclBindingFilter buildFilter(String principal, String host,
                                         String resourceType, String resourceName, String patternType,
                                         String operation, String permissionType,
                                         boolean anyAllowed) {
        ResourceType rt = parseResourceType(resourceType, anyAllowed);
        String name = str(resourceName);
        ResourcePatternFilter resourceFilter;
        if (rt == ResourceType.ANY) {
            // 资源类型不限时忽略资源名/匹配模式，等价于「全部资源」
            resourceFilter = ResourcePatternFilter.ANY;
        } else {
            if (rt == ResourceType.CLUSTER && name == null) {
                name = CLUSTER_RESOURCE_NAME;
            }
            PatternType pt = parsePatternType(patternType, anyAllowed);
            resourceFilter = new ResourcePatternFilter(rt, name, pt);
        }

        String p = str(principal);
        String h = str(host);
        AclOperation op = parseOperation(operation, anyAllowed);
        AclPermissionType perm = parsePermissionType(permissionType, anyAllowed);

        AccessControlEntryFilter entryFilter;
        if (p == null && h == null && op == AclOperation.ANY && perm == AclPermissionType.ANY) {
            entryFilter = AccessControlEntryFilter.ANY;
        } else {
            entryFilter = new AccessControlEntryFilter(p, h, op, perm);
        }
        return new AclBindingFilter(resourceFilter, entryFilter);
    }

    private Map<String, Object> toMap(AclBinding binding) {
        ResourcePattern pattern = binding.pattern();
        AccessControlEntry entry = binding.entry();
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("resourceType", pattern.resourceType().name());
        map.put("resourceName", pattern.name());
        map.put("patternType", pattern.patternType().name());
        map.put("principal", entry.principal());
        map.put("host", entry.host());
        map.put("operation", entry.operation().name());
        map.put("permissionType", entry.permissionType().name());
        return map;
    }

    /**
     * 把 Kafka 异常转换为更易读的提示：最常见的是集群未启用授权器。
     */
    private RuntimeException friendly(Throwable e) {
        Throwable root = e;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String msg = root.getMessage() == null ? root.getClass().getSimpleName() : root.getMessage();
        if (root instanceof SecurityDisabledException
                || msg.contains("No Authorizer is configured")
                || msg.contains("SecurityDisabled")) {
            return new IllegalStateException("集群未启用 ACL 授权：请在 Broker 配置 authorizer.class.name"
                    + "（如 kafka.security.authorizer.AclAuthorizer）后重试");
        }
        return new IllegalStateException(msg, root);
    }

    private String str(Object value) {
        if (value == null) return null;
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }

    private ResourceType parseResourceType(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return ResourceType.ANY;
            throw new IllegalArgumentException("资源类型不能为空");
        }
        try {
            return ResourceType.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的资源类型: " + value);
        }
    }

    private PatternType parsePatternType(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return PatternType.ANY;
            throw new IllegalArgumentException("匹配模式不能为空");
        }
        try {
            return PatternType.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的匹配模式: " + value);
        }
    }

    private AclOperation parseOperation(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return AclOperation.ANY;
            throw new IllegalArgumentException("操作类型不能为空");
        }
        try {
            return AclOperation.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的操作类型: " + value);
        }
    }

    private AclPermissionType parsePermissionType(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return AclPermissionType.ANY;
            throw new IllegalArgumentException("权限类型不能为空");
        }
        try {
            return AclPermissionType.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的权限类型: " + value);
        }
    }
}
