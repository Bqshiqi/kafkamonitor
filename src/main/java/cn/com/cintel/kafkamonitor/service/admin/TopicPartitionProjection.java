package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader.PartitionSnapshot;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 分区 → 副本因子 / 消息总量投影纯函数（仅依赖 typed DTO 与 Java 标准库）。
 * <p>
 * 收敛 TopicModule / TopologyAssembler / TelemetryModule 中重复手写的分区投影，
 * 各方法逐行保留原调用点的公式与 null 降级口径（仅搬不改）。
 */
public final class TopicPartitionProjection {

    private TopicPartitionProjection() {
    }

    /** 分区快照 → TopicInfo.PartitionInfo 列表（Topic 详情批量快照适配）。 */
    public static List<TopicInfo.PartitionInfo> toPartitionInfos(List<PartitionSnapshot> snapshots) {
        if (snapshots == null || snapshots.isEmpty()) {
            return Collections.emptyList();
        }
        List<TopicInfo.PartitionInfo> result = new ArrayList<>(snapshots.size());
        for (PartitionSnapshot s : snapshots) {
            if (s == null) continue;
            result.add(TopicInfo.PartitionInfo.builder()
                    .partition(s.partition())
                    .leader(s.leader())
                    .replicas(s.replicas())
                    .isr(s.isr())
                    .earliestOffset(s.earliestOffset())
                    .latestOffset(s.logEndOffset())
                    .build());
        }
        return result;
    }

    /** 分区数（null 安全）。 */
    public static int partitionCount(List<TopicInfo.PartitionInfo> partitions) {
        return partitions == null ? 0 : partitions.size();
    }

    /** 副本因子：取首个非空分区的 replicas 数量，无分区 / 空副本返回 0。 */
    public static int replicationFactor(List<TopicInfo.PartitionInfo> partitions) {
        if (partitions == null) return 0;
        for (TopicInfo.PartitionInfo p : partitions) {
            if (p != null && p.getReplicas() != null) {
                return p.getReplicas().size();
            }
        }
        return 0;
    }

    /** 按 latestOffset 汇总（Topic 概览 / 拓扑 / 生产者监控口径，保留原公式）。 */
    public static long totalMessages(List<TopicInfo.PartitionInfo> partitions) {
        if (partitions == null) return 0L;
        long total = 0L;
        for (TopicInfo.PartitionInfo p : partitions) {
            if (p != null) total += p.getLatestOffset();
        }
        return total;
    }

    /** 单分区可用消息数：max(0, latest - earliest)（位点快照口径）。 */
    public static long partitionMessages(PartitionSnapshot snapshot) {
        if (snapshot == null) return 0L;
        return Math.max(0L, snapshot.logEndOffset() - snapshot.earliestOffset());
    }

    /** 按 max(0, latest - earliest) 汇总分区快照（保留原公式）。 */
    public static long totalAvailableMessages(List<PartitionSnapshot> snapshots) {
        if (snapshots == null) return 0L;
        long total = 0L;
        for (PartitionSnapshot s : snapshots) {
            total += partitionMessages(s);
        }
        return total;
    }
}
