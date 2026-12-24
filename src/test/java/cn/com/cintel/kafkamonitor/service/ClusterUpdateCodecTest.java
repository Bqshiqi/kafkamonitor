package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.service.ClusterUpdateCodec.ClusterUpdate;
import cn.com.cintel.kafkamonitor.service.ClusterUpdateCodec.Patch;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：不启动 Spring，不触碰 DB / HTTP。 */
class ClusterUpdateCodecTest {

    @Test
    void decodesAllFieldsWithExactBinding() {
        Map<String, Object> input = new HashMap<>();
        input.put("clusterName", "c1");
        input.put("bootstrapServers", "host:9092");
        input.put("securityProtocol", "SASL_PLAINTEXT");
        input.put("saslMechanism", "  PLAIN  ");
        input.put("saslJaasConfig", "org.apache.kafka.common.security.plain.PlainLoginModule required;");
        input.put("sslTruststoreLocation", "/ts");
        input.put("sslTruststorePassword", "tsPwd");
        input.put("sslKeystoreLocation", "/ks");
        input.put("sslKeystorePassword", "ksPwd");
        input.put("sslKeyPassword", "keyPwd");
        input.put("enabled", false);
        input.put("connectUrl", "http://connect:8083");
        input.put("remark", "note");

        ClusterUpdate u = ClusterUpdateCodec.decode(input);

        assertEquals("c1", u.clusterName().value());
        assertEquals("host:9092", u.bootstrapServers().value());
        assertEquals("SASL_PLAINTEXT", u.securityProtocol().value());
        assertEquals("PLAIN", u.saslMechanism().value());
        assertFalse(u.clearSaslJaasConfig());
        assertEquals("org.apache.kafka.common.security.plain.PlainLoginModule required;", u.saslJaasConfig().value());
        assertEquals("/ts", u.sslTruststoreLocation().value());
        assertEquals("tsPwd", u.sslTruststorePassword().value());
        assertEquals("/ks", u.sslKeystoreLocation().value());
        assertEquals("ksPwd", u.sslKeystorePassword().value());
        assertEquals("keyPwd", u.sslKeyPassword().value());
        assertEquals(false, u.enabled().value());
        assertEquals("http://connect:8083", u.connectUrl().value());
        assertEquals("note", u.remark().value());
    }

    @Test
    void distinguishesAbsentKeyFromExplicitNull() {
        ClusterUpdate u = ClusterUpdateCodec.decode(new HashMap<>());
        assertFalse(u.clusterName().present());
        assertFalse(u.enabled().present());
        assertFalse(u.saslMechanism().present());
        assertFalse(u.saslJaasConfig().present());

        Map<String, Object> input = new HashMap<>();
        input.put("clusterName", null);
        input.put("enabled", null);
        input.put("saslMechanism", null);
        input.put("remark", null);
        ClusterUpdate explicitNull = ClusterUpdateCodec.decode(input);
        assertEquals(Patch.of(null), explicitNull.clusterName());
        assertEquals(Patch.of(null), explicitNull.enabled());
        assertEquals(Patch.of(null), explicitNull.saslMechanism());
        assertEquals(Patch.of(null), explicitNull.remark());
        assertFalse(explicitNull.bootstrapServers().present());
    }

    @Test
    void ignoresUnknownKeysAndPreservesCastSemantics() {
        Map<String, Object> input = new HashMap<>();
        input.put("unknown", "ignored");
        input.put("clusterName", "c2");
        ClusterUpdate u = ClusterUpdateCodec.decode(input);
        assertEquals("c2", u.clusterName().value());
        assertFalse(u.bootstrapServers().present());

        assertThrows(ClassCastException.class,
                () -> ClusterUpdateCodec.decode(Map.of("enabled", "not-a-boolean")));
        assertThrows(ClassCastException.class,
                () -> ClusterUpdateCodec.decode(Map.of("clusterName", 123)));
    }

    @Test
    void clearSaslJaasConfigTakesPrecedenceAndNormalizesOrBlank() {
        Map<String, Object> clear = new HashMap<>();
        clear.put("clearSaslJaasConfig", true);
        clear.put("saslJaasConfig", "org.example.LoginModule required;");
        ClusterUpdate cleared = ClusterUpdateCodec.decode(clear);
        assertTrue(cleared.clearSaslJaasConfig());
        assertEquals(Patch.of(null), cleared.saslJaasConfig());

        assertFalse(ClusterUpdateCodec.decode(Map.of("clearSaslJaasConfig", false)).clearSaslJaasConfig());

        Map<String, Object> blank = new HashMap<>();
        blank.put("saslJaasConfig", "   ");
        assertFalse(ClusterUpdateCodec.decode(blank).saslJaasConfig().present());

        Map<String, Object> nullJaas = new HashMap<>();
        nullJaas.put("saslJaasConfig", null);
        assertFalse(ClusterUpdateCodec.decode(nullJaas).saslJaasConfig().present());

        assertEquals("module;", ClusterUpdateCodec.decode(
                Map.of("saslJaasConfig", "  SASL.JAAS.CONFIG = module;  ")).saslJaasConfig().value());
        assertNull(ClusterUpdateCodec.normalizeJaasConfig("sasl.jaas.config="));
        assertEquals("user=u;", ClusterUpdateCodec.normalizeJaasConfig("sasl.jaas.config=user=u;"));
        assertEquals("plain;", ClusterUpdateCodec.normalizeJaasConfig("  plain;  "));
        assertNull(ClusterUpdateCodec.normalizeJaasConfig(null));
    }
}
