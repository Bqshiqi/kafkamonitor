package cn.com.cintel.kafkamonitor.service.admin;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 运维写操作的纯计算规划器：位点收敛、时间戳回退、副本轮转、MANUAL 校验与预览行表构建。
 * <p>仅依赖 Java 标准库与 typed 快照，不触碰 Admin / DB / 时钟；所有外部状态读取留在
 * {@link ClusterOpsModule}，配合 ADR-0011 的 {@link WriteGateway} 边界。
 */
public final class OpsPlanner {

    private OpsPlanner() {
    }

    /** 纯值对象：topic-partition 键，避免规划器依赖 kafka-clients 类型。 */
    public record PartitionKey(String topic, int partition) {
        @Override
        public String toString() {
            return topic + "-" + partition;
        }
    }

    /** 位点重置的单个分区输入（已由调用方从 Admin 解包）。 */
    public record ResetInput(PartitionKey key, long currentOffset, long earliestOffset,
                             long logEnd, long timestampOffset) {
    }

    /** 位点重置的计划行。 */
    public record ResetRow(PartitionKey key, long currentOffset, long targetOffset,
                           long earliestOffset, long logEndOffset, long currentLag,
                           long newLag, String note) {
        public Map<String, Object> toMap() {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", key.topic());
            row.put("partition", key.partition());
            row.put("currentOffset", currentOffset);
            row.put("targetOffset", targetOffset);
            row.put("earliestOffset", earliestOffset);
            row.put("logEndOffset", logEndOffset);
            row.put("currentLag", currentLag);
            row.put("newLag", newLag);
            if (note != null && !note.isEmpty()) row.put("note", note);
            return row;
        }
    }

    public record ResetResult(List<ResetRow> rows, long totalNewLag) {
    }

    /** 消息截断的计划结果与待删除位点（partition → clamped offset）。 */
    public record TruncateResult(List<Map<String, Object>> rows, Map<Integer, Long> deleteBeforeOffsets,
                                 long totalWillDelete, String effectiveMode) {
    }

    /** 目标位点收敛到 [earliest, logEnd]。 */
    public static long clampOffset(long earliest, long offset, long logEnd) {
        return Math.max(earliest, Math.min(offset, logEnd));
    }

    /** TIMESTAMP 方式未查到位点（&lt; 0）时回退到最早位点。 */
    public static long timestampFallback(long earliest, long tsOffset) {
        return tsOffset < 0 ? earliest : tsOffset;
    }

    /** 位点重置预览计划：按 mode 计算每分区目标位点、行表与总新 Lag。 */
    public static ResetResult buildResetPlan(String mode, Long offsetValue, List<ResetInput> inputs) {
        List<ResetRow> rows = new ArrayList<>();
        long totalNewLag = 0L;
        for (ResetInput in : inputs) {
            long targetOffset;
            String note = "";
            switch (mode) {
                case "EARLIEST" -> targetOffset = in.earliestOffset();
                case "OFFSET" -> {
                    targetOffset = clampOffset(in.earliestOffset(), offsetValue, in.logEnd());
                    if (targetOffset != offsetValue) note = "已收敛到 [earliest, logEnd] 区间";
                }
                case "TIMESTAMP" -> {
                    if (in.timestampOffset() < 0) {
                        targetOffset = timestampFallback(in.earliestOffset(), in.timestampOffset());
                        note = "该时间之后无消息，回退到最早位点";
                    } else {
                        targetOffset = in.timestampOffset();
                    }
                }
                default -> targetOffset = in.logEnd(); // LATEST
            }
            long newLag = Math.max(0L, in.logEnd() - targetOffset);
            totalNewLag += newLag;
            rows.add(new ResetRow(in.key(), in.currentOffset(), targetOffset,
                    in.earliestOffset(), in.logEnd(),
                    Math.max(0L, in.logEnd() - in.currentOffset()), newLag, note));
        }
        return new ResetResult(rows, totalNewLag);
    }

    /**
     * 消息截断预览计划：keepLastN / TIMESTAMP / OFFSET 三种方式的目标位点与行表。
     * timestampOffsets 为「分区 → 时间戳换算位点」，缺失或 &lt; 0 表示该时间之后无消息。
     */
    public static TruncateResult buildTruncatePlan(String mode, Long keepLastN,
                                                   Map<Integer, Long> manualOffsets,
                                                   List<PartitionSnapshotReader.PartitionSnapshot> snapshots,
                                                   Map<Integer, Long> timestampOffsets) {
        Map<Integer, Long> deleteMap = new LinkedHashMap<>();
        List<Map<String, Object>> rows = new ArrayList<>();
        long totalWillDelete = 0L;
        for (PartitionSnapshotReader.PartitionSnapshot s : snapshots) {
            long earliestOffset = s.earliestOffset();
            long logEnd = s.logEndOffset();
            Long targetOffset = null;
            String note = "";

            if (keepLastN != null) {
                targetOffset = Math.max(earliestOffset, logEnd - keepLastN);
            } else if ("TIMESTAMP".equals(mode)) {
                Long off = timestampOffsets.get(s.partition());
                if (off == null || off < 0) {
                    note = "该时间之后无消息，跳过";
                } else {
                    targetOffset = off;
                }
            } else {
                targetOffset = manualOffsets.get(s.partition());
                if (targetOffset == null) {
                    note = "未指定位点，跳过";
                }
            }

            long willDelete = 0L;
            if (targetOffset != null) {
                long clamped = clampOffset(earliestOffset, targetOffset, logEnd);
                if (clamped != targetOffset) {
                    note = "已收敛到 [earliest, logEnd] 区间";
                }
                willDelete = clamped - earliestOffset;
                if (willDelete > 0) {
                    deleteMap.put(s.partition(), clamped);
                    totalWillDelete += willDelete;
                    targetOffset = clamped;
                } else if (note.isEmpty()) {
                    note = "无数据可截断";
                }
            }

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("partition", s.partition());
            row.put("leader", s.leader());
            row.put("earliestOffset", earliestOffset);
            row.put("logEndOffset", logEnd);
            row.put("targetOffset", targetOffset);
            row.put("willDelete", willDelete);
            if (!note.isEmpty()) row.put("note", note);
            rows.add(row);
        }
        return new TruncateResult(rows, deleteMap, totalWillDelete, keepLastN != null ? "KEEP_LAST_N" : mode);
    }

    /** BALANCE 模式：从 partition % brokerIds.size() 起轮转取 replicationFactor 个 Broker。 */
    public static List<Integer> balanceReplicas(int partition, List<Integer> brokerIds, int replicationFactor) {
        int startIdx = partition % brokerIds.size();
        List<Integer> newReplicas = new ArrayList<>();
        for (int i = 0; i < replicationFactor; i++) {
            newReplicas.add(brokerIds.get((startIdx + i) % brokerIds.size()));
        }
        return newReplicas;
    }

    /** MANUAL 模式纯校验：无重复副本且所有 Broker 均在集群节点列表中。 */
    public static boolean validateManualReassign(List<Integer> replicas, List<Integer> brokerIds) {
        return new HashSet<>(replicas).size() == replicas.size() && brokerIds.containsAll(replicas);
    }

    /** MANUAL 模式校验并保留原有异常文案。 */
    public static void requireValidManualReassign(PartitionKey tp, List<Integer> replicas,
                                                  List<Integer> brokerIds) {
        if (new HashSet<>(replicas).size() != replicas.size()) {
            throw new IllegalArgumentException(tp + " 的副本列表存在重复 Broker");
        }
        List<Integer> unknown = replicas.stream().filter(id -> !brokerIds.contains(id))
                .collect(Collectors.toList());
        if (!unknown.isEmpty()) {
            throw new IllegalArgumentException(tp + " 指定的 Broker " + unknown + " 不在集群节点列表中");
        }
    }

    /** 副本重分配预览行。 */
    public static Map<String, Object> reassignRow(PartitionKey tp, List<Integer> currentReplicas,
                                                  List<Integer> newReplicas, boolean changed) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("topic", tp.topic());
        row.put("partition", tp.partition());
        row.put("currentReplicas", currentReplicas);
        row.put("newReplicas", newReplicas);
        row.put("changed", changed);
        return row;
    }
}
