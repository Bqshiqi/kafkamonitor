package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** 反射契约纯单测：凡 AuditSanitizer.isSensitive 命中的字段投影必为 null，展示字段齐全且等价。 */
class ClusterCredentialProjectionTest {

    private static final LocalDateTime CREATED = LocalDateTime.of(2026, 12, 1, 10, 0);
    private static final LocalDateTime UPDATED = LocalDateTime.of(2026, 12, 24, 10, 0);

    private static KafkaCluster populatedSource() {
        return KafkaCluster.builder()
                .id(7L)
                .clusterName("demo")
                .bootstrapServers("broker:9092")
                .securityProtocol("SASL_SSL")
                .saslMechanism("PLAIN")
                .saslJaasConfig("dummy-jaas")
                .sslTruststoreLocation("/dummy/truststore")
                .sslTruststorePassword("dummy-truststore-pass")
                .sslKeystoreLocation("/dummy/keystore")
                .sslKeystorePassword("dummy-keystore-pass")
                .sslKeyPassword("dummy-key-pass")
                .enabled(true)
                .connectUrl("http://connect:8083")
                .remark("demo remark")
                .createTime(CREATED)
                .updateTime(UPDATED)
                .build();
    }

    @Test
    void allSensitiveFieldsAreNullAndSanityCheckedAgainstSource() throws Exception {
        KafkaCluster src = populatedSource();
        KafkaCluster view = ClusterCredentialProjection.publicView(src);

        assertNotSame(src, view);
        List<String> sensitive = new ArrayList<>();
        for (Field f : declaredFields()) {
            if (AuditSanitizer.isSensitive(f.getName())) {
                sensitive.add(f.getName());
                assertNotNull(f.get(src), "源字段应非空以验证反射契约: " + f.getName());
                assertNull(f.get(view), "敏感字段必须脱敏为 null: " + f.getName());
            }
        }
        assertEquals(6, sensitive.size(), "敏感字段清单: " + sensitive);
        assertTrue(sensitive.containsAll(List.of("saslJaasConfig", "sslTruststoreLocation",
                "sslTruststorePassword", "sslKeystoreLocation", "sslKeystorePassword", "sslKeyPassword")));
    }

    @Test
    void allDisplayFieldsAreCompleteAndUnchanged() throws Exception {
        KafkaCluster src = populatedSource();
        KafkaCluster view = ClusterCredentialProjection.publicView(src);

        List<String> display = new ArrayList<>();
        for (Field f : declaredFields()) {
            if (!AuditSanitizer.isSensitive(f.getName())) {
                display.add(f.getName());
                assertNotNull(f.get(src), "源字段应非空: " + f.getName());
                assertEquals(f.get(src), f.get(view), "展示字段应原样保留: " + f.getName());
            }
        }
        assertEquals(10, display.size(), "展示字段清单: " + display);
        assertEquals(7L, view.getId());
        assertEquals("demo", view.getClusterName());
        assertEquals("broker:9092", view.getBootstrapServers());
        assertEquals("SASL_SSL", view.getSecurityProtocol());
        assertEquals("PLAIN", view.getSaslMechanism());
        assertEquals(true, view.getEnabled());
        assertEquals("http://connect:8083", view.getConnectUrl());
        assertEquals("demo remark", view.getRemark());
        assertEquals(CREATED, view.getCreateTime());
        assertEquals(UPDATED, view.getUpdateTime());
    }

    private static List<Field> declaredFields() {
        List<Field> fields = new ArrayList<>();
        for (Field f : KafkaCluster.class.getDeclaredFields()) {
            if (f.isSynthetic() || Modifier.isStatic(f.getModifiers())) continue;
            f.setAccessible(true);
            fields.add(f);
        }
        return fields;
    }
}
