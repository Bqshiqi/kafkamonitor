package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.ClusterHealthSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.GroupLagSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.PartitionIssueSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.TopicPartitionSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.TopicSnapshot;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import cn.com.cintel.kafkamonitor.service.telemetry.HealthSample;
import cn.com.cintel.kafkamonitor.service.telemetry.TelemetrySamplePort;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 巡检取数默认实现：委托现有读 module，并把原 facade 内联的「消费组 Lag / 分区重分配」
 * 两处取数下沉到读侧；不依赖 {@code KafkaClusterManager}，避免循环依赖。
 *
 * <p>所有 Map 解码均为弱转换 + 默认值；任一份取数失败时对应字段降级为
 * 空集合 / {@code success=false} / 0，且健康采集的 {@code success:false} 映射为
 * {@link ClusterHealthSnapshot#isSuccess() false}。
 */
@Service
public class DefaultClusterReadPort implements ClusterReadPort {

    private static final Logger log = LoggerFactory.getLogger(DefaultClusterReadPort.class);

    /** 与 InspectionService.MAX_RF_CONFIG_CHECK 保持一致：只读取最多 50 个业务 Topic 的配置。 */
    private static final int MAX_CONFIG_TOPICS = 50;

    /** 分区重分配查询等待超时（毫秒），经 AdminCall seam。 */
    private static final long REASSIGNMENT_TIMEOUT_MS = 10_000L;

    private final KafkaAdminService adminService;
    private final AdminCall adminCall;
    private final TelemetryModule telemetryModule;
    private final TelemetrySamplePort telemetrySamplePort;
    private final TopicModule topicModule;
    private final ConsumerGroupModule consumerGroupModule;

    public DefaultClusterReadPort(KafkaAdminService adminService, AdminCall adminCall,
                                  TelemetryModule telemetryModule, TelemetrySamplePort telemetrySamplePort,
                                  TopicModule topicModule, ConsumerGroupModule consumerGroupModule) {
        this.adminService = adminService;
        this.adminCall = adminCall;
        this.telemetryModule = telemetryModule;
        this.telemetrySamplePort = telemetrySamplePort;
        this.topicModule = topicModule;
        this.consumerGroupModule = consumerGroupModule;
    }

    @Override
    public ClusterInspectionSnapshot read(String clusterName) {
        List<TopicSnapshot> topics = readTopics(clusterName);
        return ClusterInspectionSnapshot.builder()
                .health(readHealth(clusterName))
                .topics(topics)
                .partitionIssues(readPartitionIssues(clusterName))
                .groupLag(readGroupLag(clusterName))
                .topicConfigs(readTopicConfigs(clusterName, topics))
                .reassignments(readReassignments(clusterName))
                .build();
    }

    // ==================== 委托读 module 的 4 份取数 ====================

    private ClusterHealthSnapshot readHealth(String cluster) {
        try {
            HealthSample h = telemetrySamplePort.readHealthSample(cluster);
            if (h == null || h.isEmpty()) {
                return ClusterHealthSnapshot.builder().success(false).build();
            }
            return ClusterHealthSnapshot.builder()
                    .controllerId(h.getControllerId())
                    .controllerHost(h.getControllerHost())
                    .clusterId(h.getClusterId())
                    .underReplicatedPartitions(h.getUnderReplicatedPartitions())
                    .offlinePartitions(h.getOfflinePartitions())
                    .totalReplicas(h.getTotalReplicas())
                    .inSyncReplicas(h.getInSyncReplicas())
                    .leaderDistribution(h.getLeaderDistribution())
                    .success(true)
                    .build();
        } catch (Exception e) {
            log.debug("巡检获取集群健康失败: {}", e.getMessage());
            return ClusterHealthSnapshot.builder().success(false).build();
        }
    }

    private List<TopicSnapshot> readTopics(String cluster) {
        try {
            Map<String, Object> overview = topicModule.getTopicsOverview(cluster);
            if (overview == null || !(overview.get("topics") instanceof List<?> raw)) {
                return Collections.emptyList();
            }
            List<TopicSnapshot> out = new ArrayList<>();
            for (Object item : raw) {
                if (!(item instanceof Map<?, ?> m)) continue;
                List<TopicPartitionSnapshot> parts = new ArrayList<>();
                if (m.get("partitions") instanceof List<?> rawParts) {
                    for (Object po : rawParts) {
                        if (!(po instanceof Map<?, ?> pm)) continue;
                        parts.add(TopicPartitionSnapshot.builder()
                                .partition(intVal(pm.get("partition"), 0))
                                .leader(intVal(pm.get("leader"), -1))
                                .replicas(intList(pm.get("replicas")))
                                .isr(intList(pm.get("isr")))
                                .earliestOffset(longVal(pm.get("earliestOffset")))
                                .latestOffset(longVal(pm.get("latestOffset")))
                                .build());
                    }
                }
                out.add(TopicSnapshot.builder()
                        .name(str(m.get("name")))
                        .internal(Boolean.TRUE.equals(m.get("internal")))
                        .replicationFactor(intVal(m.get("replicationFactor"), 1))
                        .partitionCount(intVal(m.get("partitionCount"), parts.size()))
                        .totalMessages(longVal(m.get("totalMessages")))
                        .consumerGroupCount(intVal(m.get("consumerGroupCount"), 0))
                        .totalLag(longVal(m.get("totalLag")))
                        .partitions(parts)
                        .build());
            }
            return out;
        } catch (Exception e) {
            log.debug("巡检获取 Topic 概览失败: {}", e.getMessage());
            return Collections.emptyList();
        }
    }

    private List<PartitionIssueSnapshot> readPartitionIssues(String cluster) {
        try {
            List<Map<String, Object>> rows = telemetryModule.getPartitionIssues(cluster);
            if (rows == null) return Collections.emptyList();
            List<PartitionIssueSnapshot> out = new ArrayList<>();
            for (Map<String, Object> p : rows) {
                if (p == null) continue;
                out.add(PartitionIssueSnapshot.builder()
                        .topic(str(p.get("topic")))
                        .partition(intVal(p.get("partition"), 0))
                        .leader(intVal(p.get("leader"), -1))
                        .replicas(intList(p.get("replicas")))
                        .isr(intList(p.get("isr")))
                        .underReplicated(Boolean.TRUE.equals(p.get("underReplicated")))
                        .offline(Boolean.TRUE.equals(p.get("offline")))
                        .build());
            }
            return out;
        } catch (Exception e) {
            log.debug("巡检获取分区问题失败: {}", e.getMessage());
            return Collections.emptyList();
        }
    }

    private Map<String, Map<String, String>> readTopicConfigs(String cluster, List<TopicSnapshot> topics) {
        try {
            List<String> names = new ArrayList<>();
            for (TopicSnapshot t : topics) {
                if (!t.isInternal() && t.getName() != null && names.size() < MAX_CONFIG_TOPICS) {
                    names.add(t.getName());
                }
            }
            if (names.isEmpty()) return Collections.emptyMap();
            Map<String, Map<String, String>> configs = topicModule.getTopicsConfigs(cluster, names);
            return configs == null ? Collections.emptyMap() : configs;
        } catch (Exception e) {
            log.debug("巡检获取 Topic 配置失败: {}", e.getMessage());
            return Collections.emptyMap();
        }
    }

    // ==================== 原 facade 内联取数下沉 ====================

    /** 下沉自 KCM.getConsumerLagForChart：复用读 module 的三轮批量 Lag 查询，失败降级空列表。 */
    private List<GroupLagSnapshot> readGroupLag(String cluster) {
        try {
            List<ConsumerGroupInfo> groups = consumerGroupModule.listConsumerGroupsWithOffsets(cluster);
            if (groups == null || groups.isEmpty()) return Collections.emptyList();
            List<GroupLagSnapshot> out = new ArrayList<>();
            for (ConsumerGroupInfo g : groups) {
                if (g == null) continue;
                long totalLag = 0;
                if (g.getOffsets() != null) {
                    for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
                        if (o != null) totalLag += o.getLag();
                    }
                }
                out.add(GroupLagSnapshot.builder()
                        .groupId(g.getGroupId())
                        .state(g.getState())
                        .totalLag(totalLag)
                        .memberCount(g.getMembers() != null ? g.getMembers().size() : 0)
                        .build());
            }
            return out;
        } catch (Exception e) {
            log.debug("巡检获取消费组 Lag 失败: {}", e.getMessage());
            return Collections.emptyList();
        }
    }

    /** 下沉自 KCM.listPartitionReassignments：巡检只需数量，等待走 AdminCall，失败降级 0。 */
    private int readReassignments(String cluster) {
        try {
            Admin adminClient = adminService.getAdminClient(cluster);
            Map<TopicPartition, PartitionReassignment> reassignments = adminCall.await(
                    adminClient.listPartitionReassignments().reassignments(),
                    REASSIGNMENT_TIMEOUT_MS, "查询分区重分配", cluster);
            return reassignments == null ? 0 : reassignments.size();
        } catch (Exception e) {
            log.debug("巡检获取分区重分配状态失败: {}", e.getMessage());
            return 0;
        }
    }

    // ==================== 弱转换工具 ====================

    private static int intVal(Object o, int def) {
        return o instanceof Number n ? n.intValue() : def;
    }

    private static long longVal(Object o) {
        if (o instanceof Number n) return n.longValue();
        if (o instanceof String s) {
            try {
                return Long.parseLong(s.trim());
            } catch (Exception ignore) {
                return 0L;
            }
        }
        return 0L;
    }

    private static String str(Object o) {
        return o == null ? null : String.valueOf(o);
    }

    private static List<Integer> intList(Object o) {
        if (!(o instanceof List<?> raw)) return Collections.emptyList();
        List<Integer> out = new ArrayList<>();
        for (Object v : raw) {
            if (v instanceof Number n) out.add(n.intValue());
        }
        return out;
    }

}
