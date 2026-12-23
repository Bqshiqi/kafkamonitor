package cn.com.cintel.kafkamonitor.service.acl;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯 ACL 规范解码测试：4 enum 解析、ANY/UNKNOWN 守卫、principal/资源名归一化、create/filter 解码。 */
class AclSpecCodecTest {

    @Test
    void parseEnumsAcceptCaseInsensitiveValues() {
        assertEquals(ResourceType.TOPIC, AclSpecCodec.parseResourceType("topic", false));
        assertEquals(PatternType.PREFIXED, AclSpecCodec.parsePatternType("Prefixed", false));
        assertEquals(AclOperation.DESCRIBE, AclSpecCodec.parseOperation("describe", false));
        assertEquals(AclPermissionType.DENY, AclSpecCodec.parsePermissionType("deny", false));
    }

    @Test
    void parseEnumsThrowChineseMessageAndKeepCauseOnUnsupportedValue() {
        IllegalArgumentException rt = assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parseResourceType("NOPE", false));
        assertEquals("不支持的资源类型: NOPE", rt.getMessage());
        assertInstanceOf(IllegalArgumentException.class, rt.getCause());

        IllegalArgumentException pt = assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parsePatternType("NOPE", false));
        assertEquals("不支持的匹配模式: NOPE", pt.getMessage());
        assertInstanceOf(IllegalArgumentException.class, pt.getCause());

        IllegalArgumentException op = assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parseOperation("NOPE", false));
        assertEquals("不支持的操作类型: NOPE", op.getMessage());
        assertInstanceOf(IllegalArgumentException.class, op.getCause());

        IllegalArgumentException perm = assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parsePermissionType("NOPE", false));
        assertEquals("不支持的权限类型: NOPE", perm.getMessage());
        assertInstanceOf(IllegalArgumentException.class, perm.getCause());
    }

    @Test
    void parseEnumsEmptyValueRespectsAnyAllowed() {
        assertEquals(ResourceType.ANY, AclSpecCodec.parseResourceType("  ", true));
        assertEquals(PatternType.ANY, AclSpecCodec.parsePatternType(null, true));
        assertEquals(AclOperation.ANY, AclSpecCodec.parseOperation("", true));
        assertEquals(AclPermissionType.ANY, AclSpecCodec.parsePermissionType(null, true));

        assertEquals("资源类型不能为空", assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parseResourceType(null, false)).getMessage());
        assertEquals("匹配模式不能为空", assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parsePatternType(" ", false)).getMessage());
        assertEquals("操作类型不能为空", assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parseOperation(null, false)).getMessage());
        assertEquals("权限类型不能为空", assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.parsePermissionType("", false)).getMessage());
    }

    @Test
    void createGuardsRejectAnyUnknownAndUnsupportedKinds() {
        assertEquals("请选择具体的资源类型（不支持 ANY / UNKNOWN）",
                assertThrows(IllegalArgumentException.class, () -> AclSpecCodec.decodeCreate(body("ANY", "TOPIC", "LITERAL", "alice", "READ", "ALLOW"))).getMessage());
        assertEquals("请选择具体的资源类型（不支持 ANY / UNKNOWN）",
                assertThrows(IllegalArgumentException.class, () -> AclSpecCodec.decodeCreate(body("UNKNOWN", "TOPIC", "LITERAL", "alice", "READ", "ALLOW"))).getMessage());
        assertEquals("请选择具体的操作类型（不支持 ANY / UNKNOWN）",
                assertThrows(IllegalArgumentException.class, () -> AclSpecCodec.decodeCreate(body("TOPIC", "t1", "LITERAL", "alice", "ANY", "ALLOW"))).getMessage());
        assertEquals("请选择具体的操作类型（不支持 ANY / UNKNOWN）",
                assertThrows(IllegalArgumentException.class, () -> AclSpecCodec.decodeCreate(body("TOPIC", "t1", "LITERAL", "alice", "UNKNOWN", "ALLOW"))).getMessage());
        assertEquals("匹配模式只支持 LITERAL / PREFIXED",
                assertThrows(IllegalArgumentException.class, () -> AclSpecCodec.decodeCreate(body("TOPIC", "t1", "MATCH", "alice", "READ", "ALLOW"))).getMessage());
        assertEquals("权限类型只支持 ALLOW / DENY",
                assertThrows(IllegalArgumentException.class, () -> AclSpecCodec.decodeCreate(body("TOPIC", "t1", "LITERAL", "alice", "READ", "UNKNOWN"))).getMessage());
        assertEquals("资源名不能为空",
                assertThrows(IllegalArgumentException.class, () -> AclSpecCodec.decodeCreate(body("TOPIC", "", "LITERAL", "alice", "READ", "ALLOW"))).getMessage());
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.decodeCreate(body("TOPIC", "t1", "LITERAL", " ", "READ", "ALLOW"))).getMessage()
                .contains("Principal 不能为空"));
    }

    @Test
    void normalizePrincipalAddsUserPrefixOnlyWhenMissing() {
        assertEquals("User:alice", AclSpecCodec.normalizePrincipal("alice"));
        assertEquals("User:alice", AclSpecCodec.normalizePrincipal("User:alice"));
        assertEquals("Group:dev", AclSpecCodec.normalizePrincipal("Group:dev"));
        assertEquals("User:alice", AclSpecCodec.normalizePrincipal(" alice "));
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> AclSpecCodec.normalizePrincipal("  ")).getMessage().contains("Principal 不能为空"));
    }

    @Test
    void normalizeResourceNameFillsKafkaClusterOnlyForCluster() {
        assertEquals("kafka-cluster", AclSpecCodec.normalizeResourceName(ResourceType.CLUSTER, null));
        assertEquals("kafka-cluster", AclSpecCodec.normalizeResourceName(ResourceType.CLUSTER, " "));
        assertEquals("custom", AclSpecCodec.normalizeResourceName(ResourceType.CLUSTER, "custom"));
        assertNull(AclSpecCodec.normalizeResourceName(ResourceType.TOPIC, null));
        assertEquals("orders", AclSpecCodec.normalizeResourceName(ResourceType.TOPIC, " orders "));
    }

    @Test
    void decodeCreateBuildsTypedSpecWithNormalization() {
        AclSpec spec = AclSpecCodec.decodeCreate(body(" topic ", " orders ", "literal", "alice", "read", "allow"));
        assertEquals(ResourceType.TOPIC, spec.resourceType());
        assertEquals("orders", spec.resourceName());
        assertEquals(PatternType.LITERAL, spec.patternType());
        assertEquals("User:alice", spec.principal());
        assertNull(spec.host());
        assertEquals(AclOperation.READ, spec.operation());
        assertEquals(AclPermissionType.ALLOW, spec.permissionType());

        Map<String, Object> cluster = body("CLUSTER", null, "LITERAL", "User:admin", "DESCRIBE", "DENY");
        cluster.put("host", "10.0.0.1");
        AclSpec clusterSpec = AclSpecCodec.decodeCreate(cluster);
        assertEquals("kafka-cluster", clusterSpec.resourceName());
        assertEquals("User:admin", clusterSpec.principal());
        assertEquals("10.0.0.1", clusterSpec.host());
        assertEquals(AclPermissionType.DENY, clusterSpec.permissionType());
    }

    @Test
    void decodeFilterBuildsTypedFilterAndPreservesAnySemantics() {
        AclFilter all = AclSpecCodec.decodeFilter(null, null, null, null, null, null, null, true);
        assertTrue(all.anyAllowed());
        assertEquals(ResourceType.ANY, all.resourceType());
        assertEquals(PatternType.ANY, all.patternType());
        assertNull(all.principal());
        assertEquals(AclOperation.ANY, all.operation());
        assertEquals(AclPermissionType.ANY, all.permissionType());

        AclFilter shortName = AclSpecCodec.decodeFilter("alice", " * ", "cluster", null,
                "literal", "read", "allow", true);
        assertEquals("User:alice", shortName.principal());
        assertEquals("*", shortName.host());
        assertEquals(ResourceType.CLUSTER, shortName.resourceType());
        assertEquals("kafka-cluster", shortName.resourceName());
        assertEquals(PatternType.LITERAL, shortName.patternType());
        assertEquals(AclOperation.READ, shortName.operation());
        assertEquals(AclPermissionType.ALLOW, shortName.permissionType());

        // rt=ANY 时忽略资源名/匹配模式，与原 Service 行为一致
        AclFilter anyRt = AclSpecCodec.decodeFilter("User:bob", null, "ANY", "ignored",
                "INVALID", "ANY", "ANY", true);
        assertEquals(PatternType.ANY, anyRt.patternType());
        assertEquals("User:bob", anyRt.principal());
    }

    private static Map<String, Object> body(String resourceType, String resourceName, String patternType,
                                            String principal, String operation, String permissionType) {
        Map<String, Object> body = new HashMap<>();
        body.put("resourceType", resourceType);
        body.put("resourceName", resourceName);
        body.put("patternType", patternType);
        body.put("principal", principal);
        body.put("operation", operation);
        body.put("permissionType", permissionType);
        return body;
    }
}
