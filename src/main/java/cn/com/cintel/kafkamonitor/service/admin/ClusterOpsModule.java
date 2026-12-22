package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewPartitionReassignment;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * 集群写操作模块：承接 11 个写操作（topic / consumer-group / partition 分组）。
 * <p>外部状态读取与预览计算分离：Admin 状态读取与写提交经注入的 module / gateway，
 * 纯计算经 {@link OpsPlanner}；所有 Admin 读取维持裸 {@code get()} 无超时（严守 ADR-0011）。
 * KafkaClusterManager 仅做 facade 委托，controller 与 HTTP 契约不变。
 */
@Service
public class ClusterOpsModule {

    private static final Logger log = LoggerFactory.getLogger(ClusterOpsModule.class);

    private final WriteGateway writeGateway;
    private final KafkaAdminService adminService;
    private final TopicModule topicModule;
    private final ConsumerGroupModule consumerGroupModule;
    private final PartitionSnapshotReader snapshotReader;

    public ClusterOpsModule(WriteGateway writeGateway,
                            KafkaAdminService adminService,
                            TopicModule topicModule,
                            ConsumerGroupModule consumerGroupModule,
                            PartitionSnapshotReader snapshotReader) {
        this.writeGateway = writeGateway;
        this.adminService = adminService;
        this.topicModule = topicModule;
        this.consumerGroupModule = consumerGroupModule;
        this.snapshotReader = snapshotReader;
    }

    // ==================== Topic 写操作 ====================

    /** 创建Topic */
    public void createTopic(String clusterName, String topicName, int partitions, short replicationFactor,
                            Map<String, String> configs) throws ExecutionException, InterruptedException {
        NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
        if (configs != null && !configs.isEmpty()) {
            newTopic.configs(configs);
        }

        writeGateway.createTopics(clusterName, Collections.singletonList(newTopic));
    }

    /** 批量创建Topic */
    public void createTopicsBatch(String clusterName, List<Map<String, Object>> topics)
            throws ExecutionException, InterruptedException {
        List<NewTopic> newTopics = topics.stream().map(topic -> {
            NewTopic newTopic = new NewTopic(
                    (String) topic.get("name"),
                    (Integer) topic.getOrDefault("partitions", 1),
                    ((Number) topic.getOrDefault("replicationFactor", 1)).shortValue()
            );

            @SuppressWarnings("unchecked")
            Map<String, String> configs = (Map<String, String>) topic.get("configs");
            if (configs != null && !configs.isEmpty()) {
                newTopic.configs(configs);
            }

            return newTopic;
        }).collect(Collectors.toList());

        writeGateway.createTopics(clusterName, newTopics);
    }

    /** 删除Topic */
    public void deleteTopic(String clusterName, String topicName)
            throws ExecutionException, InterruptedException {
        writeGateway.deleteTopics(clusterName, Collections.singletonList(topicName));
        topicModule.cleanupDeletedTopic(clusterName, topicName);
    }

    /** 增加分区 */
    public void increasePartitions(String clusterName, String topicName, int newPartitionCount)
            throws ExecutionException, InterruptedException {
        // 前置校验：Kafka 仅支持增加分区，减少分区会直接失败，这里给出明确提示
        TopicInfo current = topicModule.getTopicDetail(clusterName, topicName);
        int currentCount = current != null && current.getPartitions() != null
                ? current.getPartitions().size() : 0;
        if (newPartitionCount <= currentCount) {
            throw new IllegalArgumentException("分区数只能增加：当前 " + currentCount
                    + " 个，请求 " + newPartitionCount + " 个");
        }

        Map<String, NewPartitions> newPartitionsMap = new HashMap<>();
        newPartitionsMap.put(topicName, NewPartitions.increaseTo(newPartitionCount));

        writeGateway.createPartitions(clusterName, newPartitionsMap);
    }

    /** 更新Broker配置 */
    public void updateBrokerConfig(String clusterName, int brokerId, Map<String, String> configs)
            throws ExecutionException, InterruptedException {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
        List<AlterConfigOp> alterConfigOps = configs.entrySet().stream()
                .map(entry -> new AlterConfigOp(
                        new ConfigEntry(entry.getKey(), entry.getValue()),
                        AlterConfigOp.OpType.SET
                ))
                .collect(Collectors.toList());

        Map<ConfigResource, Collection<AlterConfigOp>> operations = Collections.singletonMap(resource, alterConfigOps);
        writeGateway.incrementalAlterConfigs(clusterName, operations);
    }

    /**
     * 批量修改 Topic 配置：值为空表示恢复 Broker 默认值（DELETE 操作），否则 SET。
     *
     * @return 生效的 Topic 数量
     */
    public int updateTopicsConfig(String clusterName, List<String> topics, Map<String, String> configs) throws Exception {
        if (topics == null || topics.isEmpty()) {
            throw new IllegalArgumentException("请至少选择一个 Topic");
        }
        if (configs == null || configs.isEmpty()) {
            throw new IllegalArgumentException("没有需要修改的配置项");
        }

        Map<String, String> effective = new LinkedHashMap<>();
        configs.forEach((name, value) -> {
            if (name != null && !name.isBlank()) {
                effective.put(name.trim(), value == null ? null : value.trim());
            }
        });
        if (effective.isEmpty()) {
            throw new IllegalArgumentException("没有需要修改的配置项");
        }

        List<AlterConfigOp> alterOps = new ArrayList<>();
        effective.forEach((name, value) -> {
            if (value == null || value.isEmpty()) {
                // 空值 = 恢复 Broker 默认配置
                alterOps.add(new AlterConfigOp(new ConfigEntry(name, null), AlterConfigOp.OpType.DELETE));
            } else {
                alterOps.add(new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET));
            }
        });

        Map<ConfigResource, Collection<AlterConfigOp>> operations = new LinkedHashMap<>();
        for (String topic : topics) {
            if (topic != null && !topic.isBlank()) {
                operations.put(new ConfigResource(ConfigResource.Type.TOPIC, topic.trim()), alterOps);
            }
        }
        if (operations.isEmpty()) {
            throw new IllegalArgumentException("请至少选择一个 Topic");
        }

        writeGateway.incrementalAlterConfigs(clusterName, operations, 15, TimeUnit.SECONDS);
        log.info("批量修改 Topic 配置: cluster={} topics={} configs={}",
                clusterName, operations.keySet().size(), effective.keySet());
        return operations.size();
    }

    // ==================== Consumer Group 写操作 ====================

    /**
     * 重置消费者组消费位点（预览 / 执行）。
     * <p>支持 4 种方式：EARLIEST（最早）/ LATEST（最新）/ OFFSET（统一指定位点）/ TIMESTAMP（按时间点）。
     * 目标位点会自动收敛到 [earliest, logEnd]；时间方式下若该时间之后没有消息则回退到最早位点。
     * <p>执行前校验组内无活跃成员——Kafka 不允许对仍有在线消费者的组提交位点。
     *
     * @param preview true=只计算并返回预览表，不提交
     */
    public Map<String, Object> resetConsumerGroupOffsets(String clusterName, String groupId,
                                                         Map<String, Object> request, boolean preview)
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        String mode = String.valueOf(request.getOrDefault("mode", "LATEST")).toUpperCase(Locale.ROOT);
        Long offsetValue = toLong(request.get("offset"));
        Long timestamp = toLong(request.get("timestamp"));
        List<String> topicFilter = toStringList(request.get("topics"));

        if ("OFFSET".equals(mode) && offsetValue == null) {
            throw new IllegalArgumentException("「指定 offset」方式必须提供 offset");
        }
        if ("TIMESTAMP".equals(mode) && timestamp == null) {
            throw new IllegalArgumentException("「按时间」方式必须提供 timestamp（毫秒时间戳）");
        }

        // 1. 组内已提交位点决定重置范围
        Map<TopicPartition, OffsetAndMetadata> committed;
        try {
            committed = adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
        } catch (Exception e) {
            throw new IllegalArgumentException("读取消费组位点失败（组可能不存在）: " + e.getMessage());
        }
        if (committed == null || committed.isEmpty()) {
            throw new IllegalArgumentException("消费组 " + groupId + " 没有已提交位点，无需重置");
        }

        List<TopicPartition> targets = committed.keySet().stream()
                .filter(tp -> topicFilter.isEmpty() || topicFilter.contains(tp.topic()))
                .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                .collect(Collectors.toList());
        if (targets.isEmpty()) {
            throw new IllegalArgumentException("所选 Topic 在该消费组中没有已提交位点");
        }

        // 2. 批量取 earliest / latest（时间方式再取一次 forTimestamp）
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest = adminClient.listOffsets(
                targets.stream().collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.earliest()))).all().get();
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest = adminClient.listOffsets(
                targets.stream().collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()))).all().get();
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> byTime = new HashMap<>();
        if ("TIMESTAMP".equals(mode)) {
            byTime = adminClient.listOffsets(targets.stream()
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.forTimestamp(timestamp)))).all().get();
        }

        // 3. 规划每个分区的目标位点与预览行
        List<OpsPlanner.ResetInput> inputs = new ArrayList<>();
        for (TopicPartition tp : targets) {
            long currentOffset = committed.get(tp).offset();
            long earliestOffset = earliest.containsKey(tp) ? earliest.get(tp).offset() : 0L;
            long logEnd = latest.containsKey(tp) ? latest.get(tp).offset() : 0L;
            long tsOffset = byTime.containsKey(tp) ? byTime.get(tp).offset() : -1L;
            inputs.add(new OpsPlanner.ResetInput(
                    new OpsPlanner.PartitionKey(tp.topic(), tp.partition()),
                    currentOffset, earliestOffset, logEnd, tsOffset));
        }
        OpsPlanner.ResetResult plan = OpsPlanner.buildResetPlan(mode, offsetValue, inputs);
        Map<TopicPartition, OffsetAndMetadata> newOffsets = new LinkedHashMap<>();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (OpsPlanner.ResetRow r : plan.rows()) {
            newOffsets.put(new TopicPartition(r.key().topic(), r.key().partition()),
                    new OffsetAndMetadata(r.targetOffset()));
            rows.add(r.toMap());
        }
        long totalNewLag = plan.totalNewLag();

        // 4. 执行（组内必须无活跃成员）
        if (!preview) {
            ConsumerGroupDescription desc = adminClient.describeConsumerGroups(Collections.singletonList(groupId))
                    .describedGroups().get(groupId).get();
            int memberCount = desc.members() != null ? desc.members().size() : 0;
            if (memberCount > 0) {
                throw new IllegalArgumentException("消费组仍有 " + memberCount
                        + " 个活跃成员，请先停止所有消费者实例后再重置位点");
            }
            writeGateway.alterConsumerGroupOffsets(clusterName, groupId, newOffsets);
            consumerGroupModule.invalidateCache(clusterName);
            log.info("已重置消费组 {} 位点: mode={}, 分区数={}", groupId, mode, newOffsets.size());
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("groupId", groupId);
        data.put("mode", mode);
        data.put("preview", preview);
        data.put("rowCount", rows.size());
        data.put("totalNewLag", totalNewLag);
        data.put("rows", rows);
        return data;
    }

    /** 删除消费者组。Kafka 仅允许删除没有活跃成员的组。 */
    public void deleteConsumerGroup(String clusterName, String groupId)
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        ConsumerGroupDescription desc = adminClient.describeConsumerGroups(Collections.singletonList(groupId))
                .describedGroups().get(groupId).get();
        int memberCount = desc.members() != null ? desc.members().size() : 0;
        if (memberCount > 0) {
            throw new IllegalArgumentException("消费组仍有 " + memberCount
                    + " 个活跃成员，请先停止所有消费者实例后再删除");
        }
        writeGateway.deleteConsumerGroups(clusterName, Collections.singletonList(groupId));
        consumerGroupModule.invalidateCache(clusterName);
        log.info("已删除消费组: {}/{}", clusterName, groupId);
    }

    // ==================== Partition 写操作 ====================

    /**
     * 按位点截断 Topic 消息（预览 / 执行，即推进 low watermark）。
     * <p>三种方式：keepLastN（每分区仅保留最近 N 条）/ TIMESTAMP（截断该时间之前的消息）/
     * OFFSET（逐分区指定位点）。目标位点收敛到 [earliest, logEnd]，不会低于当前最早位点。
     * <p>⚠️ 截断不可恢复，且会同步作用于该分区的所有副本。
     *
     * @param preview true=只计算并返回预览表，不执行
     */
    public Map<String, Object> truncateTopicRecords(String clusterName, String topicName,
                                                    Map<String, Object> request, boolean preview)
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        String mode = String.valueOf(request.getOrDefault("mode", "OFFSET")).toUpperCase(Locale.ROOT);
        Long keepLastN = toLong(request.get("keepLastN"));
        Long timestamp = toLong(request.get("timestamp"));

        if (keepLastN != null && keepLastN <= 0) {
            throw new IllegalArgumentException("「保留最近 N 条」中的 N 必须大于 0");
        }
        if (keepLastN == null && "TIMESTAMP".equals(mode) && timestamp == null) {
            throw new IllegalArgumentException("按时间截断必须提供 timestamp（毫秒时间戳）");
        }

        List<PartitionSnapshotReader.PartitionSnapshot> snapshots =
                snapshotReader.describe(clusterName, Collections.singletonList(topicName));
        if (snapshots.isEmpty()) {
            throw new IllegalArgumentException("Topic " + topicName + " 不存在或没有分区");
        }

        // OFFSET 方式：逐分区指定位点 { partitions: [ {partition, offset} ] }
        Map<Integer, Long> manualOffsets = new HashMap<>();
        if (request.get("partitions") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> m) {
                    Long p = toLong(m.get("partition"));
                    Long off = toLong(m.get("offset"));
                    if (p != null && off != null) {
                        manualOffsets.put(p.intValue(), off);
                    }
                }
            }
        }

        // TIMESTAMP 方式：批量把时间点换算成位点
        Map<Integer, Long> timestampOffsets = new HashMap<>();
        if (keepLastN == null && "TIMESTAMP".equals(mode)) {
            Map<TopicPartition, OffsetSpec> specs = new LinkedHashMap<>();
            for (PartitionSnapshotReader.PartitionSnapshot s : snapshots) {
                specs.put(new TopicPartition(topicName, s.partition()), OffsetSpec.forTimestamp(timestamp));
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> byTime =
                    adminClient.listOffsets(specs).all().get();
            for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e : byTime.entrySet()) {
                timestampOffsets.put(e.getKey().partition(), e.getValue().offset());
            }
        }

        OpsPlanner.TruncateResult plan = OpsPlanner.buildTruncatePlan(
                mode, keepLastN, manualOffsets, snapshots, timestampOffsets);
        Map<TopicPartition, RecordsToDelete> deleteMap = new LinkedHashMap<>();
        plan.deleteBeforeOffsets().forEach((partition, offset) ->
                deleteMap.put(new TopicPartition(topicName, partition), RecordsToDelete.beforeOffset(offset)));
        List<Map<String, Object>> rows = plan.rows();
        long totalWillDelete = plan.totalWillDelete();

        if (!preview) {
            if (deleteMap.isEmpty()) {
                throw new IllegalArgumentException("没有可截断的数据（目标位点未超过当前最早位点）");
            }
            writeGateway.deleteRecords(clusterName, deleteMap);
            log.info("已截断 Topic {} 消息: mode={}, 分区数={}, 删除条数≈{}",
                    topicName, mode, deleteMap.size(), totalWillDelete);
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("topic", topicName);
        data.put("mode", plan.effectiveMode());
        data.put("preview", preview);
        data.put("partitionCount", rows.size());
        data.put("totalWillDelete", totalWillDelete);
        data.put("rows", rows);
        return data;
    }

    /**
     * 分区副本重分配（预览 / 执行）。
     * <p>两种模式：
     * <ul>
     *   <li><b>BALANCE</b>：按 Broker 列表轮转生成目标副本列表（保持原副本数），使副本与首选 Leader 尽量均摊；</li>
     *   <li><b>MANUAL</b>：逐分区指定目标副本列表
     *       （{@code assignments: { "topic": [ {"partition":0, "replicas":[1,2]} ] } }）。</li>
     * </ul>
     * 已在重分配中的分区会被跳过，避免任务冲突；重分配为异步过程，可用
     * {@code KafkaClusterManager.listPartitionReassignments} 查看进度。
     *
     * @param preview true=只返回方案，不执行
     */
    public Map<String, Object> reassignPartitions(String clusterName, Map<String, Object> request, boolean preview)
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        String mode = String.valueOf(request.getOrDefault("mode", "BALANCE")).toUpperCase(Locale.ROOT);

        List<Integer> brokerIds = adminClient.describeCluster().nodes().get().stream()
                .map(Node::id).sorted().collect(Collectors.toList());
        if (brokerIds.isEmpty()) {
            throw new IllegalArgumentException("无法获取集群 Broker 列表");
        }

        // 进行中的重分配：同分区不可重复提交
        Set<TopicPartition> inProgress = new HashSet<>();
        try {
            inProgress.addAll(adminClient.listPartitionReassignments().reassignments().get().keySet());
        } catch (Exception e) {
            log.debug("读取进行中的重分配失败: {}", e.getMessage());
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        Map<TopicPartition, Optional<NewPartitionReassignment>> plans = new LinkedHashMap<>();
        int unchanged = 0;
        int skipped = 0;

        if ("MANUAL".equals(mode)) {
            Map<?, ?> assignments = request.get("assignments") instanceof Map<?, ?> m ? m : Collections.emptyMap();
            for (Map.Entry<?, ?> entry : assignments.entrySet()) {
                String topic = String.valueOf(entry.getKey());
                if (!(entry.getValue() instanceof List<?> parts)) continue;
                for (Object o : parts) {
                    if (!(o instanceof Map<?, ?> pm)) continue;
                    Long p = toLong(pm.get("partition"));
                    List<Integer> replicas = toIntList(pm.get("replicas"));
                    if (p == null || replicas.isEmpty()) continue;
                    TopicPartition tp = new TopicPartition(topic, p.intValue());
                    if (inProgress.contains(tp)) {
                        skipped++;
                        continue;
                    }
                    OpsPlanner.PartitionKey key = new OpsPlanner.PartitionKey(topic, p.intValue());
                    OpsPlanner.requireValidManualReassign(key, replicas, brokerIds);
                    plans.put(tp, Optional.of(new NewPartitionReassignment(replicas)));
                    rows.add(OpsPlanner.reassignRow(key, null, replicas, true));
                }
            }
        } else {
            List<String> topics = toStringList(request.get("topics"));
            if (topics.isEmpty()) {
                topics = topicModule.listTopics(clusterName, false).stream().map(TopicInfo::getName).collect(Collectors.toList());
            }
            if (topics.isEmpty()) {
                throw new IllegalArgumentException("集群中没有可重分配的 Topic");
            }
            for (PartitionSnapshotReader.PartitionSnapshot s : snapshotReader.describe(clusterName, topics)) {
                TopicPartition tp = new TopicPartition(s.topic(), s.partition());
                if (inProgress.contains(tp)) {
                    skipped++;
                    continue;
                }
                int rf = Math.min(Math.max(s.replicas().size(), 1), brokerIds.size());
                List<Integer> newReplicas = OpsPlanner.balanceReplicas(s.partition(), brokerIds, rf);
                if (newReplicas.equals(s.replicas())) {
                    unchanged++;
                    continue;
                }
                plans.put(tp, Optional.of(new NewPartitionReassignment(newReplicas)));
                rows.add(OpsPlanner.reassignRow(new OpsPlanner.PartitionKey(s.topic(), s.partition()),
                        s.replicas(), newReplicas, true));
            }
        }

        if (!preview) {
            if (plans.isEmpty()) {
                throw new IllegalArgumentException("没有需要调整的分区（副本分布已均衡，或分区正在重分配中）");
            }
            writeGateway.alterPartitionReassignments(clusterName, plans);
            log.info("已提交副本重分配: mode={}, 分区数={}", mode, plans.size());
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("mode", mode);
        data.put("preview", preview);
        data.put("brokerIds", brokerIds);
        data.put("changedCount", plans.size());
        data.put("unchangedCount", unchanged);
        data.put("skippedCount", skipped);
        data.put("inProgressCount", inProgress.size());
        data.put("rows", rows);
        return data;
    }

    /**
     * Leader 选举。
     * <p>PREFERRED（优选，推荐）：把 Leader 切回首选副本，不指定分区时作用于全集群，不丢数据；
     * UNCLEAN（强制）：必须明确指定分区，可能丢数据（首选副本不在 ISR 时强制切主）。
     */
    public Map<String, Object> electLeaders(String clusterName, Map<String, Object> request)
            throws ExecutionException, InterruptedException {
        String electionType = String.valueOf(request.getOrDefault("electionType", "PREFERRED")).toUpperCase(Locale.ROOT);
        boolean unclean = "UNCLEAN".equals(electionType);

        Set<TopicPartition> partitions = new LinkedHashSet<>();
        if (request.get("partitions") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> m) {
                    Long p = toLong(m.get("partition"));
                    if (m.get("topic") != null && p != null) {
                        partitions.add(new TopicPartition(String.valueOf(m.get("topic")), p.intValue()));
                    }
                }
            }
        }
        if (unclean && partitions.isEmpty()) {
            throw new IllegalArgumentException("强制选举（UNCLEAN）必须明确指定分区，该操作可能造成数据丢失");
        }

        try {
            writeGateway.electLeaders(clusterName, unclean ? ElectionType.UNCLEAN : ElectionType.PREFERRED,
                    partitions.isEmpty() ? null : partitions);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Leader 选举失败: " + rootMessage(e));
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("electionType", unclean ? "UNCLEAN" : "PREFERRED");
        data.put("scope", partitions.isEmpty() ? "全集群" : partitions.size() + " 个分区");
        data.put("partitionCount", partitions.size());
        return data;
    }

    /** 取最底层异常信息 */
    private static String rootMessage(Throwable t) {
        Throwable c = t;
        while (c.getCause() != null) {
            c = c.getCause();
        }
        return c.getMessage() != null ? c.getMessage() : String.valueOf(t.getMessage());
    }

    private static Long toLong(Object value) {
        if (value == null) return null;
        if (value instanceof Number n) return n.longValue();
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static List<Integer> toIntList(Object value) {
        List<Integer> list = new ArrayList<>();
        if (value instanceof List<?> l) {
            for (Object o : l) {
                Long n = toLong(o);
                if (n != null) list.add(n.intValue());
            }
        }
        return list;
    }

    private static List<String> toStringList(Object value) {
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
}
