package cn.com.cintel.kafkamonitor.service.acl;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;

import java.util.Locale;
import java.util.Map;

/**
 * ACL 规范解码 seam（纯静态，仅依赖 Kafka 客户端 enum，无 Spring/DB 依赖）。
 * <p>统一 4 个 enum 的解析、中文异常文案（保留 cause）、principal 前缀与 CLUSTER 资源名归一化，
 * 并区分 create（严格守卫）与 filter（允许 ANY）两种场景。
 */
public final class AclSpecCodec {

    /** 集群级 ACL 的资源名固定值 */
    public static final String CLUSTER_RESOURCE_NAME = "kafka-cluster";

    private static final String USER_PREFIX = "User:";

    private AclSpecCodec() {
    }

    public static ResourceType parseResourceType(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return ResourceType.ANY;
            throw new IllegalArgumentException("资源类型不能为空");
        }
        try {
            return ResourceType.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的资源类型: " + v, e);
        }
    }

    public static PatternType parsePatternType(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return PatternType.ANY;
            throw new IllegalArgumentException("匹配模式不能为空");
        }
        try {
            return PatternType.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的匹配模式: " + v, e);
        }
    }

    public static AclOperation parseOperation(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return AclOperation.ANY;
            throw new IllegalArgumentException("操作类型不能为空");
        }
        try {
            return AclOperation.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的操作类型: " + v, e);
        }
    }

    public static AclPermissionType parsePermissionType(String value, boolean anyAllowed) {
        String v = str(value);
        if (v == null) {
            if (anyAllowed) return AclPermissionType.ANY;
            throw new IllegalArgumentException("权限类型不能为空");
        }
        try {
            return AclPermissionType.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的权限类型: " + v, e);
        }
    }

    /** 未写前缀时按 Kafka 约定补 "User:"；空值抛异常。 */
    public static String normalizePrincipal(String principal) {
        String p = str(principal);
        if (p == null) {
            throw new IllegalArgumentException("Principal 不能为空（如 User:alice）");
        }
        return p.contains(":") ? p : USER_PREFIX + p;
    }

    /** CLUSTER 类型且资源名为空时补 {@code kafka-cluster}；其它原样返回。 */
    public static String normalizeResourceName(ResourceType resourceType, String name) {
        String n = str(name);
        if (resourceType == ResourceType.CLUSTER && n == null) {
            return CLUSTER_RESOURCE_NAME;
        }
        return n;
    }

    /** 解码新增 ACL 的请求体：按 create 语义执行严格守卫与归一化。 */
    public static AclSpec decodeCreate(Map<String, Object> body) {
        String resourceTypeStr = str(body.get("resourceType"));
        String resourceNameStr = str(body.get("resourceName"));
        String patternTypeStr = str(body.get("patternType"));
        String principalStr = str(body.get("principal"));
        String host = str(body.get("host"));
        String operationStr = str(body.get("operation"));
        String permissionTypeStr = str(body.get("permissionType"));

        ResourceType resourceType = parseResourceType(resourceTypeStr, false);
        if (resourceType == ResourceType.ANY || resourceType == ResourceType.UNKNOWN) {
            throw new IllegalArgumentException("请选择具体的资源类型（不支持 ANY / UNKNOWN）");
        }

        String resourceName = normalizeResourceName(resourceType, resourceNameStr);
        if (resourceName == null) {
            throw new IllegalArgumentException("资源名不能为空");
        }

        PatternType patternType = parsePatternType(patternTypeStr, false);
        if (patternType != PatternType.LITERAL && patternType != PatternType.PREFIXED) {
            throw new IllegalArgumentException("匹配模式只支持 LITERAL / PREFIXED");
        }

        String principal = normalizePrincipal(principalStr);

        AclOperation operation = parseOperation(operationStr, false);
        if (operation == AclOperation.ANY || operation == AclOperation.UNKNOWN) {
            throw new IllegalArgumentException("请选择具体的操作类型（不支持 ANY / UNKNOWN）");
        }

        AclPermissionType permissionType = parsePermissionType(permissionTypeStr, false);
        if (permissionType != AclPermissionType.ALLOW && permissionType != AclPermissionType.DENY) {
            throw new IllegalArgumentException("权限类型只支持 ALLOW / DENY");
        }

        return new AclSpec(resourceType, resourceName, patternType, principal, host, operation, permissionType);
    }

    /** 解码查询/删除的 8 个过滤参数：空值按 anyAllowed 映射为 ANY，短名 principal 补 User:。 */
    public static AclFilter decodeFilter(String principal, String host,
                                         String resourceType, String resourceName, String patternType,
                                         String operation, String permissionType, boolean anyAllowed) {
        ResourceType rt = parseResourceType(resourceType, anyAllowed);
        String name = normalizeResourceName(rt, resourceName);
        // 资源类型不限时忽略资源名/匹配模式，等价于「全部资源」（保持原 Service 语义）
        PatternType pt = rt == ResourceType.ANY ? PatternType.ANY : parsePatternType(patternType, anyAllowed);
        String p = str(principal);
        if (p != null) {
            p = normalizePrincipal(p);
        }
        return new AclFilter(rt, name, pt, p, str(host),
                parseOperation(operation, anyAllowed), parsePermissionType(permissionType, anyAllowed),
                anyAllowed);
    }

    private static String str(Object value) {
        if (value == null) return null;
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }
}
