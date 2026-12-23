package cn.com.cintel.kafkamonitor.service.acl;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;

/**
 * 解码后的 ACL 过滤条件（typed seam），7 个字段均可空，承载 Kafka 客户端 enum。
 *
 * @param anyAllowed 是否允许空值等价于 ANY（查询/删除场景为 true）
 */
public record AclFilter(
        ResourceType resourceType,
        String resourceName,
        PatternType patternType,
        String principal,
        String host,
        AclOperation operation,
        AclPermissionType permissionType,
        boolean anyAllowed) {
}
