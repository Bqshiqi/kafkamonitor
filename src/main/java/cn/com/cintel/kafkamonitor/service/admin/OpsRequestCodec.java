package cn.com.cintel.kafkamonitor.service.admin;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 运维写请求 typed 解码 seam（ADR 0032）：把 Controller / Module 的 Map 请求参数解为 typed record，
 * 并统一 admin 包的弱转工具。纯 Java（仅标准库），无 Spring / DB / Kafka 客户端依赖，不取数、不写、不读时钟。
 *
 * <p>弱转保留原三处来源的不同语义：{@code toStringList}/{@code toInt}/{@code normalizeMode} 沿用
 * {@link BatchPlanner} 的归一化规则，{@code toStringListLoose}/{@code toLong}/{@code toIntList}
 * 沿用 {@link ClusterOpsModule} 的宽松规则，{@code toIntVal}/{@code toLongVal}/{@code intListOfNumbers}
 * 沿用 {@link DefaultClusterReadPort} 的 Number 优先规则。
 */
public final class OpsRequestCodec {

    private OpsRequestCodec() {
    }

    // ==================== typed request records ====================

    public record CreateTopicRequest(String name, int partitions, short replicationFactor,
                                     Map<String, String> configs) {
    }

    public record UpdateTopicsConfigRequest(List<String> topics, Map<String, String> configs) {
    }

    public record ConsumeRequest(String topic, String groupId, int maxMessages, long timeoutMs) {
    }

    public record ConsumeFromOffsetRequest(String topic, int partition, long offset,
                                           int maxMessages, long timeoutMs) {
    }

    public record ResetOffsetsRequest(String mode, Long offset, Long timestamp, List<String> topics) {
    }

    public record TruncateRecordsRequest(String mode, Long keepLastN, Long timestamp,
                                         Map<Integer, Long> partitions) {
    }

    public record ManualAssignment(int partition, List<Integer> replicas) {
    }

    public record ReassignPartitionsRequest(String mode,
                                            Map<String, List<ManualAssignment>> assignments,
                                            List<String> topics) {
    }

    public record PartitionRef(String topic, int partition) {
    }

    public record ElectLeadersRequest(String electionType, Set<PartitionRef> partitions) {
    }

    // ==================== 解码入口 ====================

    /** 创建 Topic（Controller 单条与 Module 批量共用同一规则）。 */
    public static CreateTopicRequest decodeCreateTopic(Object raw) {
        Map<String, Object> m = asMap(raw);
        String name = asString(m.get("name"));
        int partitions = toInt(m.get("partitions"), 1);
        short replicationFactor = (short) toInt(m.get("replicationFactor"), 1);
        return new CreateTopicRequest(name, partitions, replicationFactor, toStringMap(m.get("configs")));
    }

    /** 批量修改 Topic 配置。 */
    public static UpdateTopicsConfigRequest decodeUpdateTopicsConfig(Object raw) {
        Map<String, Object> m = asMap(raw);
        return new UpdateTopicsConfigRequest(toStringListLoose(m.get("topics")),
                toStringMap(m.get("configs")));
    }

    /** 消费消息；defaultGroupId 由调用方构造（避免 seam 依赖时钟）。 */
    public static ConsumeRequest decodeConsume(Object raw, String defaultGroupId) {
        Map<String, Object> m = asMap(raw);
        String groupId = m.containsKey("groupId") ? asString(m.get("groupId")) : defaultGroupId;
        return new ConsumeRequest(asString(m.get("topic")), groupId,
                toInt(m.get("maxMessages"), 100), toLong(m.get("timeoutMs"), 5000L));
    }

    /** 从指定 offset 消费；partition / offset 为必填，缺失时抛 IllegalArgumentException。 */
    public static ConsumeFromOffsetRequest decodeConsumeFromOffset(Object raw) {
        Map<String, Object> m = asMap(raw);
        Integer partition = toIntOrNull(m.get("partition"));
        Long offset = toLong(m.get("offset"));
        if (partition == null || offset == null) {
            throw new IllegalArgumentException("从指定 offset 消费必须提供 partition 与 offset");
        }
        return new ConsumeFromOffsetRequest(asString(m.get("topic")), partition, offset,
                toInt(m.get("maxMessages"), 100), toLong(m.get("timeoutMs"), 5000L));
    }

    /** 位点重置：mode 默认 LATEST，OFFSET 必须有 offset，TIMESTAMP 必须有 timestamp。 */
    public static ResetOffsetsRequest decodeResetOffsets(Object raw) {
        Map<String, Object> m = asMap(raw);
        String mode = normalizeUpper(m.getOrDefault("mode", "LATEST"), "LATEST");
        Long offset = toLong(m.get("offset"));
        Long timestamp = toLong(m.get("timestamp"));
        List<String> topics = toStringListLoose(m.get("topics"));
        if ("OFFSET".equals(mode) && offset == null) {
            throw new IllegalArgumentException("「指定 offset」方式必须提供 offset");
        }
        if ("TIMESTAMP".equals(mode) && timestamp == null) {
            throw new IllegalArgumentException("「按时间」方式必须提供 timestamp（毫秒时间戳）");
        }
        return new ResetOffsetsRequest(mode, offset, timestamp, topics);
    }

    /** 消息截断：mode 默认 OFFSET，keepLastN 优先，TIMESTAMP 且无 keepLastN 必须有 timestamp。 */
    public static TruncateRecordsRequest decodeTruncateRecords(Object raw) {
        Map<String, Object> m = asMap(raw);
        String mode = normalizeUpper(m.getOrDefault("mode", "OFFSET"), "OFFSET");
        Long keepLastN = toLong(m.get("keepLastN"));
        Long timestamp = toLong(m.get("timestamp"));
        if (keepLastN != null && keepLastN <= 0) {
            throw new IllegalArgumentException("「保留最近 N 条」中的 N 必须大于 0");
        }
        if (keepLastN == null && "TIMESTAMP".equals(mode) && timestamp == null) {
            throw new IllegalArgumentException("按时间截断必须提供 timestamp（毫秒时间戳）");
        }
        Map<Integer, Long> partitions = new LinkedHashMap<>();
        if (m.get("partitions") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> pm) {
                    Long p = toLong(pm.get("partition"));
                    Long off = toLong(pm.get("offset"));
                    if (p != null && off != null) {
                        partitions.put(p.intValue(), off);
                    }
                }
            }
        }
        return new TruncateRecordsRequest(mode, keepLastN, timestamp, partitions);
    }

    /** 分区副本重分配：MANUAL 解码 assignments，BALANCE 解码 topics。 */
    public static ReassignPartitionsRequest decodeReassignPartitions(Object raw) {
        Map<String, Object> m = asMap(raw);
        String mode = normalizeUpper(m.getOrDefault("mode", "BALANCE"), "BALANCE");
        Map<String, List<ManualAssignment>> assignments = new LinkedHashMap<>();
        if (m.get("assignments") instanceof Map<?, ?> rawAssignments) {
            for (Map.Entry<?, ?> entry : rawAssignments.entrySet()) {
                if (!(entry.getValue() instanceof List<?> parts)) continue;
                String topic = asString(entry.getKey());
                List<ManualAssignment> decoded = new ArrayList<>();
                for (Object o : parts) {
                    if (!(o instanceof Map<?, ?> pm)) continue;
                    Long p = toLong(pm.get("partition"));
                    List<Integer> replicas = toIntList(pm.get("replicas"));
                    if (p != null && !replicas.isEmpty()) {
                        decoded.add(new ManualAssignment(p.intValue(), replicas));
                    }
                }
                assignments.put(topic, decoded);
            }
        }
        return new ReassignPartitionsRequest(mode, assignments, toStringListLoose(m.get("topics")));
    }

    /** Leader 选举：electionType 默认 PREFERRED，partitions 去重并保持顺序。 */
    public static ElectLeadersRequest decodeElectLeaders(Object raw) {
        Map<String, Object> m = asMap(raw);
        String electionType = normalizeUpper(m.getOrDefault("electionType", "PREFERRED"), "PREFERRED");
        Set<PartitionRef> partitions = new LinkedHashSet<>();
        if (m.get("partitions") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> pm) {
                    Long p = toLong(pm.get("partition"));
                    if (pm.get("topic") != null && p != null) {
                        partitions.add(new PartitionRef(asString(pm.get("topic")), p.intValue()));
                    }
                }
            }
        }
        if ("UNCLEAN".equals(electionType) && partitions.isEmpty()) {
            throw new IllegalArgumentException("强制选举（UNCLEAN）必须明确指定分区，该操作可能造成数据丢失");
        }
        return new ElectLeadersRequest(electionType, partitions);
    }

    // ==================== 统一弱转工具 ====================

    /** BatchPlanner 风格：仅 List，trim、去空串、去重并保持顺序。 */
    public static List<String> toStringList(Object value) {
        List<String> out = new ArrayList<>();
        if (value instanceof List<?> list) {
            for (Object o : list) {
                if (o == null) continue;
                String s = String.valueOf(o).trim();
                if (!s.isEmpty() && !out.contains(s)) out.add(s);
            }
        }
        return out;
    }

    /** ClusterOpsModule 风格：List 或单个 String，去空白字符串，不 trim、不去重。 */
    public static List<String> toStringListLoose(Object value) {
        List<String> list = new ArrayList<>();
        if (value instanceof List<?> l) {
            for (Object o : l) {
                if (o != null && !String.valueOf(o).isBlank()) list.add(String.valueOf(o));
            }
        } else if (value instanceof String s && !s.isBlank()) {
            list.add(s);
        }
        return list;
    }

    /** BatchPlanner 风格：Double.parseDouble 弱转整数，失败回退默认值。 */
    public static int toInt(Object value, int defaultValue) {
        if (value == null) return defaultValue;
        try {
            return (int) Double.parseDouble(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static Integer toIntOrNull(Object value) {
        if (value == null) return null;
        try {
            return (int) Double.parseDouble(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** ClusterOpsModule 风格：Number 或字符串 parseLong，非法值返回 null。 */
    public static Long toLong(Object value) {
        if (value == null) return null;
        if (value instanceof Number n) return n.longValue();
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** 弱转 long，非法值回退 defaultVal（巡检读侧风格）。 */
    public static long toLong(Object value, long defaultVal) {
        Long parsed = toLong(value);
        return parsed == null ? defaultVal : parsed;
    }

    /** 弱转 long，非法值回退 0（巡检读侧风格）。 */
    public static long toLongVal(Object value) {
        return toLong(value, 0L);
    }

    /** Number 优先的 int 弱转，非 Number 回退 defaultVal（巡检读侧风格）。 */
    public static int toIntVal(Object value, int defaultVal) {
        return value instanceof Number n ? n.intValue() : defaultVal;
    }

    /** ClusterOpsModule 风格：List 中弱转整数，非法元素跳过。 */
    public static List<Integer> toIntList(Object value) {
        List<Integer> list = new ArrayList<>();
        if (value instanceof List<?> l) {
            for (Object o : l) {
                Long n = toLong(o);
                if (n != null) list.add(n.intValue());
            }
        }
        return list;
    }

    /** 巡检读侧风格：仅接受 List 中的 Number 元素。 */
    public static List<Integer> intListOfNumbers(Object value) {
        if (!(value instanceof List<?> raw)) return Collections.emptyList();
        List<Integer> out = new ArrayList<>();
        for (Object v : raw) {
            if (v instanceof Number n) out.add(n.intValue());
        }
        return out;
    }

    /** null → null，其余 String.valueOf。 */
    public static String asString(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    /** BatchPlanner 扩分区 mode：仅 SET 有效，其余一律 INCREASE。 */
    public static String normalizeMode(Object raw) {
        String mode = raw == null ? "INCREASE" : String.valueOf(raw).trim().toUpperCase(Locale.ROOT);
        return "SET".equals(mode) ? "SET" : "INCREASE";
    }

    /** 运维 mode / electionType 归一化：trim 后大写，null 用默认值。 */
    public static String normalizeUpper(Object raw, String defaultVal) {
        return raw == null ? defaultVal : String.valueOf(raw).trim().toUpperCase(Locale.ROOT);
    }

    private static Map<String, Object> asMap(Object raw) {
        if (raw instanceof Map<?, ?> m) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : m.entrySet()) {
                if (e.getKey() != null) out.put(String.valueOf(e.getKey()), e.getValue());
            }
            return out;
        }
        return Collections.emptyMap();
    }

    private static Map<String, String> toStringMap(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) return Collections.emptyMap();
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : m.entrySet()) {
            if (e.getKey() != null) {
                out.put(String.valueOf(e.getKey()), e.getValue() == null ? null : String.valueOf(e.getValue()));
            }
        }
        return out;
    }
}
