package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * 批量编排的纯计算规划器（ADR-0019）：请求参数归一化、内部 Topic 判断、缩容 / 不存在跳过、
 * 行表投影与 CSV 扁平化。仅依赖 Java 标准库与 typed DTO，不触碰 Admin / DB / 时钟。
 * 外部状态读取与写入仍留在 Controller，编排骨架为「取数 → 调 planner → 写」。
 */
public final class BatchPlanner {

    private BatchPlanner() {
    }

    // ==================== 通用参数归一化（原 KafkaController:333-352） ====================

    /** 把请求里的列表参数归一化：去空白、去空串、去重并保持顺序。 */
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

    /** 弱转整数：解析失败回退默认值。 */
    public static int toInt(Object value, int defaultValue) {
        if (value == null) return defaultValue;
        try {
            return (int) Double.parseDouble(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /** 内部 Topic 判断：约定 {@code __} 前缀，无配置化前缀规则。 */
    public static boolean isInternalTopic(String name) {
        return name != null && name.startsWith("__");
    }

    /** mode 归一化：仅 SET 有效，其余一律 INCREASE。 */
    public static String normalizeMode(Object raw) {
        String mode = raw == null ? "INCREASE" : String.valueOf(raw).trim().toUpperCase();
        return "SET".equals(mode) ? "SET" : "INCREASE";
    }

    // ==================== 批量删除计划（原 KafkaController:207-231） ====================

    /** 删除计划行：write=true 表示需 Controller 执行 deleteTopic 写。 */
    public record DeleteRow(String topic, boolean write, String skipMessage) {
        /**
         * 行表投影（契约字段：topic / success / message）。skip 行直接定稿；write 行按写结果填充。
         */
        public Map<String, Object> toMap(boolean success, String message) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", topic);
            if (!write) {
                row.put("success", false);
                row.put("message", skipMessage);
                return row;
            }
            row.put("success", success);
            row.put("message", message);
            return row;
        }
    }

    public record DeletePlan(List<DeleteRow> rows) {
    }

    /**
     * 删除计划（纯计算）：内部 Topic 标记 skip，其余标记 write。
     *
     * @param existingNames 调用方传入的只读存在性快照；<b>本方法有意不消费</b>：原实现不预检存在性，
     *                      而是直接执行删除写、以写异常作为失败依据。为逐字保持 HTTP 契约不读取该集合。
     */
    public static DeletePlan planDeleteTopics(List<String> topics, Set<String> existingNames,
                                              Predicate<String> isInternal) {
        return planDeleteTopics(topics, isInternal);
    }

    public static DeletePlan planDeleteTopics(List<String> topics, Predicate<String> isInternal) {
        List<DeleteRow> rows = new ArrayList<>();
        for (String topic : topics) {
            boolean internal = isInternal.test(topic);
            rows.add(new DeleteRow(topic, !internal, internal ? "内部 Topic 不允许删除" : null));
        }
        return new DeletePlan(rows);
    }

    // ==================== 批量扩分区计划（原 KafkaController:258-323） ====================

    /** 扩分区计划行：write=true 表示需 Controller 执行 increasePartitions 写。 */
    public record IncreaseRow(String topic, boolean write, boolean skipped,
                              Integer fromPartitions, Integer toPartitionsIfSkipped,
                              String skipMessage, int newCount) {
        /**
         * 行表投影。字段顺序与原 HashMap 的 put 顺序一致：
         * topic, [fromPartitions], success, [skipped], [toPartitions], message。
         */
        public Map<String, Object> toMap(Boolean success, String writeMessage) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", topic);
            if (fromPartitions != null) row.put("fromPartitions", fromPartitions);
            row.put("success", !write ? Boolean.FALSE : Boolean.TRUE.equals(success));
            if (!write) {
                if (skipped) row.put("skipped", true);
                if (toPartitionsIfSkipped != null) row.put("toPartitions", toPartitionsIfSkipped);
                row.put("message", skipMessage);
                return row;
            }
            row.put("toPartitions", newCount);
            row.put("message", writeMessage);
            return row;
        }
    }

    public record BatchPlan(String mode, List<IncreaseRow> rows) {
    }

    /** 分区快照：从 TopicInfo 列表提取 topic → 当前分区数（原 KafkaController:270-274）。 */
    public static Map<String, Integer> snapshotPartitions(List<TopicInfo> topics) {
        Map<String, Integer> current = new LinkedHashMap<>();
        for (TopicInfo info : topics) {
            int count = info.getPartitions() == null ? 0 : info.getPartitions().size();
            current.put(info.getName(), count);
        }
        return current;
    }

    /**
     * 扩分区计划（纯计算）：mode 归一化、分区快照筛选、newCount 计算、内部 / 不存在 / 缩容跳过、行表。
     * 不调用 Admin / DB / 时钟；快照由调用方从 listTopics 取得后传入。
     */
    public static BatchPlan planIncreasePartitions(List<String> topics, Object rawMode,
                                                   int increaseBy, int targetCount,
                                                   List<TopicInfo> snapshot,
                                                   Predicate<String> isInternal) {
        String mode = normalizeMode(rawMode);
        Map<String, Integer> current = snapshotPartitions(snapshot);
        List<IncreaseRow> rows = new ArrayList<>();
        for (String topic : topics) {
            if (isInternal.test(topic)) {
                rows.add(new IncreaseRow(topic, false, true, null, null,
                        "内部 Topic 不支持扩分区", 0));
                continue;
            }
            Integer now = current.get(topic);
            if (now == null) {
                rows.add(new IncreaseRow(topic, false, false, null, null, "Topic 不存在", 0));
                continue;
            }
            int newCount = "SET".equals(mode) ? targetCount : now + increaseBy;
            if (newCount <= now) {
                rows.add(new IncreaseRow(topic, false, true, now, now,
                        "当前已有 " + now + " 个分区，不满足扩分区条件", newCount));
                continue;
            }
            rows.add(new IncreaseRow(topic, true, false, now, null, null, newCount));
        }
        return new BatchPlan(mode, rows);
    }

    // ==================== 导出投影与 CSV 扁平化（原 ExportController:61-117,159-182） ====================

    /** 消费者组 → CSV 行投影，字段顺序与原实现逐字段一致。 */
    public static Map<String, Object> projectConsumerGroup(ConsumerGroupInfo g) {
        long totalLag = 0, totalMessages = 0, totalCommitted = 0;
        int partitions = 0;
        for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
            totalLag += o.getLag();
            totalMessages += o.getLogEndOffset();
            totalCommitted += o.getCurrentOffset();
            partitions += 1;
        }
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("groupId", g.getGroupId());
        row.put("state", g.getState());
        row.put("protocol", g.getProtocol());
        row.put("groupType", g.getGroupType());
        row.put("memberCount", g.getMembers() != null ? g.getMembers().size() : 0);
        row.put("topicCount", g.getOffsets().stream()
                .map(ConsumerGroupInfo.TopicOffsetInfo::getTopic).distinct().count());
        row.put("partitionCount", partitions);
        row.put("totalLag", totalLag);
        row.put("totalMessages", totalMessages);
        row.put("totalCommitted", totalCommitted);
        return row;
    }

    /** Topic → CSV 行投影，字段顺序与原实现逐字段一致。 */
    public static Map<String, Object> projectTopic(TopicInfo t) {
        List<TopicInfo.PartitionInfo> partitions = t.getPartitions() != null
                ? t.getPartitions() : new ArrayList<>();
        int partitionCount = partitions.size();
        long totalSize = 0, totalMsg = 0;
        for (TopicInfo.PartitionInfo p : partitions) {
            totalSize += p.getSize();
            totalMsg += (p.getLatestOffset() - p.getEarliestOffset());
        }
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", t.getName());
        row.put("internal", t.isInternal());
        row.put("partitionCount", partitionCount);
        row.put("totalSize", totalSize);
        row.put("totalMessages", totalMsg);
        return row;
    }

    /** CSV 扁平化：表头取首行 keySet，逐行转义；空列表返回原占位文案。 */
    public static String toCsv(List<Map<String, Object>> data) {
        if (data.isEmpty()) {
            return "无数据\r\n";
        }
        StringBuilder sb = new StringBuilder();
        List<String> headers = new ArrayList<>(data.get(0).keySet());
        sb.append(String.join(",", headers)).append("\r\n");
        for (Map<String, Object> row : data) {
            List<String> cells = new ArrayList<>();
            for (String h : headers) {
                Object v = row.get(h);
                cells.add(escapeCsv(v == null ? "" : v.toString()));
            }
            sb.append(String.join(",", cells)).append("\r\n");
        }
        return sb.toString();
    }

    public static String escapeCsv(String value) {
        if (value.contains(",") || value.contains("\"") || value.contains("\r") || value.contains("\n")) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }
}
