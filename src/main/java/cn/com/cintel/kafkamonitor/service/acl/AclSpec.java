package cn.com.cintel.kafkamonitor.service.acl;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;

/**
 * 解码后的 ACL 规格（typed seam），承载 Kafka 客户端 enum。
 * <p>字段均已由 {@link AclSpecCodec} 校验/归一化，可直接构造 Kafka {@code AclBinding}。
 */
public record AclSpec(
        ResourceType resourceType,
        String resourceName,
        PatternType patternType,
        String principal,
        String host,
        AclOperation operation,
        AclPermissionType permissionType) {
}
