package cn.com.cintel.kafkamonitor.service.admin;

import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka {@link Config} / {@link ConfigEntry} 与配置 Map / AlterConfigOp 的纯编解码（ADR 0047）。
 *
 * <p>无 Spring / DB 依赖，只搬运原分散在 {@code TopicModule} 与 {@code ClusterOpsModule} 的
 * 5 处转换；各调用点的超时与 {@code includeSynonyms}、敏感脱敏与空值=DELETE 语义逐点不变。
 */
public final class ConfigCodec {

    private ConfigCodec() {
    }

    /** 变更操作模式：SET 一律 SET；SET_OR_DELETE 把 null / 空串转为 DELETE（值写 null）。 */
    public enum OpMode {
        SET,
        SET_OR_DELETE
    }

    /** {@link Config} → {@code name → value}（不做敏感脱敏，逐条 put，保留 null value）。 */
    public static Map<String, String> toValueMap(Config config) {
        Map<String, String> values = new HashMap<>();
        if (config == null) {
            return values;
        }
        for (ConfigEntry entry : config.entries()) {
            values.put(entry.name(), entry.value());
        }
        return values;
    }

    /** {@link Config} → 配置明细行（敏感项 value 置 null，按 name 升序；与历史输出字段逐项一致）。 */
    public static List<Map<String, Object>> toEntryRows(Config config) {
        List<Map<String, Object>> entries = new ArrayList<>();
        if (config != null) {
            for (ConfigEntry entry : config.entries()) {
                boolean sensitive = entry.isSensitive();
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("name", entry.name());
                item.put("value", sensitive ? null : entry.value());
                item.put("source", entry.source() == null ? null : entry.source().name());
                item.put("isDefault", entry.source() == ConfigEntry.ConfigSource.DEFAULT_CONFIG);
                item.put("isReadOnly", entry.isReadOnly());
                item.put("isSensitive", sensitive);
                entries.add(item);
            }
        }
        entries.sort(Comparator.comparing(m -> String.valueOf(m.get("name"))));
        return entries;
    }

    /** 默认 SET 模式构造变更操作（与 updateBrokerConfig 原语义一致，不过滤、不 trim）。 */
    public static List<AlterConfigOp> toAlterOps(Map<String, String> configs) {
        return toAlterOps(configs, OpMode.SET);
    }

    /** 按模式构造变更操作；仅 SET_OR_DELETE 对 null / 空串产出 DELETE（ConfigEntry 值为 null）。 */
    public static List<AlterConfigOp> toAlterOps(Map<String, String> configs, OpMode mode) {
        List<AlterConfigOp> ops = new ArrayList<>();
        if (configs == null) {
            return ops;
        }
        for (Map.Entry<String, String> entry : configs.entrySet()) {
            String name = entry.getKey();
            String value = entry.getValue();
            boolean delete = mode == OpMode.SET_OR_DELETE && (value == null || value.isEmpty());
            ops.add(new AlterConfigOp(
                    new ConfigEntry(name, delete ? null : value),
                    delete ? AlterConfigOp.OpType.DELETE : AlterConfigOp.OpType.SET));
        }
        return ops;
    }
}
