package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 巡检集群实时健康快照：由 {@code ClusterReadPort} 一次性产出，供巡检评分消费。
 *
 * <p>只装集群实时健康数据；指标值、活跃告警数、阈值配置仍由各自的独立输入提供。
 * 各字段均有空值/默认构造，便于取数失败时降级为「空集合 / success=false / 0」。
 */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
public class ClusterInspectionSnapshot {

    @Builder.Default
    private ClusterHealthSnapshot health = new ClusterHealthSnapshot();

    @Builder.Default
    private List<TopicSnapshot> topics = Collections.emptyList();

    @Builder.Default
    private List<PartitionIssueSnapshot> partitionIssues = Collections.emptyList();

    @Builder.Default
    private List<GroupLagSnapshot> groupLag = Collections.emptyList();

    @Builder.Default
    private Map<String, Map<String, String>> topicConfigs = Collections.emptyMap();

    @Builder.Default
    private int reassignments = 0;

    /** 全量降级快照：健康标记失败，其余字段为空集合 / 0。 */
    public static ClusterInspectionSnapshot empty() {
        return ClusterInspectionSnapshot.builder().build();
    }

    /** 集群健康快照（对应 TelemetryModule.getClusterHealth 的 typed 投影）。 */
    @Data
    @Builder(toBuilder = true)
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ClusterHealthSnapshot {
        @Builder.Default
        private Integer controllerId = -1;
        private String controllerHost;
        private String clusterId;
        private int underReplicatedPartitions;
        private int offlinePartitions;
        private int totalReplicas;
        private int inSyncReplicas;
        @Builder.Default
        private Map<Integer, Integer> leaderDistribution = Collections.emptyMap();
        private boolean success;
    }

    /** Topic 概览快照（对应 TopicModule.getTopicsOverview 的 typed 投影）。 */
    @Data
    @Builder(toBuilder = true)
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TopicSnapshot {
        private String name;
        private boolean internal;
        private int replicationFactor;
        private int partitionCount;
        private long totalMessages;
        private int consumerGroupCount;
        private long totalLag;
        @Builder.Default
        private List<TopicPartitionSnapshot> partitions = Collections.emptyList();
    }

    /** Topic 分区明细快照。 */
    @Data
    @Builder(toBuilder = true)
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TopicPartitionSnapshot {
        private int partition;
        private int leader;
        @Builder.Default
        private List<Integer> replicas = Collections.emptyList();
        @Builder.Default
        private List<Integer> isr = Collections.emptyList();
        private long earliestOffset;
        private long latestOffset;
    }

    /** 副本不足 / 离线分区明细快照（对应 TelemetryModule.getPartitionIssues）。 */
    @Data
    @Builder(toBuilder = true)
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PartitionIssueSnapshot {
        private String topic;
        private int partition;
        private int leader;
        @Builder.Default
        private List<Integer> replicas = Collections.emptyList();
        @Builder.Default
        private List<Integer> isr = Collections.emptyList();
        private boolean underReplicated;
        private boolean offline;
    }

    /** 消费组 Lag 快照（对应 KCM.getConsumerLagForChart 的 typed 投影）。 */
    @Data
    @Builder(toBuilder = true)
    @NoArgsConstructor
    @AllArgsConstructor
    public static class GroupLagSnapshot {
        private String groupId;
        private String state;
        private long totalLag;
        private int memberCount;
    }
}
