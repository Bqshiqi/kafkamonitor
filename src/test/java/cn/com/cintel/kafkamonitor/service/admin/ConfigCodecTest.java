package cn.com.cintel.kafkamonitor.service.admin;

import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：ConfigEntry ↔ Config 编解码、敏感脱敏、默认值、空值=DELETE 与 null 处理。 */
class ConfigCodecTest {

    private static ConfigEntry entry(String name, String value, ConfigEntry.ConfigSource source,
                                     boolean readOnly, boolean sensitive) {
        // Kafka 4.x 构造器参数顺序：(name, value, source, isSensitive, isReadOnly, ...)
        return new ConfigEntry(name, value, source, sensitive, readOnly, null, null, null);
    }

    @Test
    void toValueMapKeepsRawValuesIncludingSensitiveAndNull() {
        Config config = new Config(List.of(
                entry("retention.ms", "60000", ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG, false, false),
                entry("secret.key", "raw-secret", ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG, false, true),
                entry("null.entry", null, ConfigEntry.ConfigSource.DEFAULT_CONFIG, false, false)));

        Map<String, String> values = ConfigCodec.toValueMap(config);

        assertEquals(3, values.size());
        assertEquals("60000", values.get("retention.ms"));
        assertEquals("raw-secret", values.get("secret.key")); // toValueMap 不脱敏
        assertTrue(values.containsKey("null.entry"));
        assertNull(values.get("null.entry"));
        assertTrue(ConfigCodec.toValueMap(null).isEmpty());
    }

    @Test
    void toEntryRowsMasksSensitiveAndMarksDefaultsAndSortsByName() {
        Config config = new Config(List.of(
                entry("z.plain", "v", ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG, false, false),
                entry("s.secret", "raw-secret", ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG, true, true),
                entry("a.default", "1000", ConfigEntry.ConfigSource.DEFAULT_CONFIG, true, false)));

        List<Map<String, Object>> rows = ConfigCodec.toEntryRows(config);

        assertEquals(List.of("a.default", "s.secret", "z.plain"),
                rows.stream().map(m -> m.get("name")).toList());

        Map<String, Object> def = rows.get(0);
        assertEquals("1000", def.get("value"));
        assertEquals("DEFAULT_CONFIG", def.get("source"));
        assertEquals(true, def.get("isDefault"));
        assertEquals(true, def.get("isReadOnly"));
        assertEquals(false, def.get("isSensitive"));

        Map<String, Object> secret = rows.get(1);
        assertNull(secret.get("value")); // 敏感项脱敏为 null
        assertEquals("DYNAMIC_TOPIC_CONFIG", secret.get("source"));
        assertEquals(false, secret.get("isDefault"));
        assertEquals(true, secret.get("isReadOnly"));
        assertEquals(true, secret.get("isSensitive"));

        assertTrue(ConfigCodec.toEntryRows(null).isEmpty());
    }

    @Test
    void toEntryRowsHandlesNullSource() {
        Config config = new Config(List.of(entry("k", "v", null, false, false)));
        List<Map<String, Object>> rows = ConfigCodec.toEntryRows(config);
        assertEquals(1, rows.size());
        assertNull(rows.get(0).get("source"));
        assertEquals(false, rows.get(0).get("isDefault"));
    }

    @Test
    void toAlterOpsSetModeKeepsNullAndEmptyValues() {
        Map<String, String> configs = new LinkedHashMap<>();
        configs.put("a", "1");
        configs.put("b", null);
        configs.put("c", "");

        List<AlterConfigOp> ops = ConfigCodec.toAlterOps(configs);

        assertEquals(3, ops.size());
        assertEquals("a", ops.get(0).configEntry().name());
        assertEquals("1", ops.get(0).configEntry().value());
        assertEquals(AlterConfigOp.OpType.SET, ops.get(0).opType());
        assertEquals("b", ops.get(1).configEntry().name());
        assertNull(ops.get(1).configEntry().value());
        assertEquals(AlterConfigOp.OpType.SET, ops.get(1).opType());
        assertEquals("c", ops.get(2).configEntry().name());
        assertEquals("", ops.get(2).configEntry().value());
        assertEquals(AlterConfigOp.OpType.SET, ops.get(2).opType());
    }

    @Test
    void toAlterOpsSetOrDeleteTreatsNullOrEmptyAsDelete() {
        Map<String, String> effective = new LinkedHashMap<>();
        effective.put("retention.ms", "60000");
        effective.put("cleanup.policy", "");
        effective.put("compression.type", null);

        List<AlterConfigOp> ops = ConfigCodec.toAlterOps(effective, ConfigCodec.OpMode.SET_OR_DELETE);

        assertEquals(3, ops.size());
        assertEquals("retention.ms", ops.get(0).configEntry().name());
        assertEquals("60000", ops.get(0).configEntry().value());
        assertEquals(AlterConfigOp.OpType.SET, ops.get(0).opType());
        assertEquals("cleanup.policy", ops.get(1).configEntry().name());
        assertNull(ops.get(1).configEntry().value());
        assertEquals(AlterConfigOp.OpType.DELETE, ops.get(1).opType());
        assertEquals("compression.type", ops.get(2).configEntry().name());
        assertNull(ops.get(2).configEntry().value());
        assertEquals(AlterConfigOp.OpType.DELETE, ops.get(2).opType());
        assertTrue(ConfigCodec.toAlterOps(null, ConfigCodec.OpMode.SET_OR_DELETE).isEmpty());
    }
}
