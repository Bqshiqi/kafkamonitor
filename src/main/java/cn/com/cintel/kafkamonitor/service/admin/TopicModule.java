package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.entity.TopicRecord;
import cn.com.cintel.kafkamonitor.repository.ConsumerStatTopicRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Topic 读取模块：列表 / 详情 / 配置 / 位点 / 概览，以及 TopicRecord 持久化与 DB 回退。
 * <p>
 * 所有带显式超时的 Admin Future 等待统一经 {@link AdminCall} seam（仅机械部分）；
 * 降级策略（DB 回退 / 空 TopicInfo / 跳过单个 Topic）留在本模块各调用点。
 * 写操作仍留在 KafkaClusterManager，本模块不触碰写路径。
 */
@Service
public class TopicModule {

    private static final Logger log = LoggerFactory.getLogger(TopicModule.class);

    private static final long LIST_TIMEOUT_MS = 10_000L;
    private static final long DESCRIBE_TIMEOUT_MS = 5_000L;
    private static final long DETAIL_TIMEOUT_MS = 10_000L;
    private static final long OFFSET_TIMEOUT_MS = 5_000L;
    private static final long ENDOFFSET_TIMEOUT_MS = 30_000L;
    private static final long CONFIG_TIMEOUT_MS = 20_000L;

    private final KafkaAdminService adminService;
    private final AdminCall adminCall;
    private final TopicRecordRepository topicRecordRepository;
    private final ConsumerStatTopicRepository statTopicRepository;
    private final ConsumerGroupModule consumerGroupModule;

    public TopicModule(KafkaAdminService adminService, AdminCall adminCall,
                       TopicRecordRepository topicRecordRepository,
                       ConsumerStatTopicRepository statTopicRepository,
                       ConsumerGroupModule consumerGroupModule) {
        this.adminService = adminService;
        this.adminCall = adminCall;
        this.topicRecordRepository = topicRecordRepository;
        this.statTopicRepository = statTopicRepository;
        this.consumerGroupModule = consumerGroupModule;
    }

    // ==================== 列表 / 持久化 / 回退 ====================

    /** 获取所有 Topic 列表（含分区数、副本因子），并持久化到 MySQL。 */
    public List<TopicInfo> listTopics(String clusterName, boolean includeInternal) {
        Admin adminClient = adminService.getAdminClient(clusterName);
        ListTopicsOptions options = new ListTopicsOptions();
        options.listInternal(includeInternal);
        options.timeoutMs((int) LIST_TIMEOUT_MS);

        try {
            Set<String> topicNames = adminCall.await(
                    adminClient.listTopics(options).names(), LIST_TIMEOUT_MS, "查询 Topic 列表", clusterName);

            if (topicNames.isEmpty()) {
                persistTopicRecords(clusterName, Collections.emptyList(), topicNames, includeInternal);
                return Collections.emptyList();
            }

            List<String> nameList = new ArrayList<>(topicNames);
            int batchSize = 50;
            List<TopicInfo> allTopics = new ArrayList<>();

            for (int i = 0; i < nameList.size(); i += batchSize) {
                int end = Math.min(i + batchSize, nameList.size());
                List<String> batch = nameList.subList(i, end);
                try {
                    DescribeTopicsResult describeResult = adminClient.describeTopics(batch,
                            new DescribeTopicsOptions().timeoutMs((int) LIST_TIMEOUT_MS));
                    @SuppressWarnings("deprecation")
                    Map<String, KafkaFuture<TopicDescription>> futureMap = describeResult.topicNameValues();
                    for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : futureMap.entrySet()) {
                        try {
                            TopicDescription td = adminCall.await(
                                    entry.getValue(), DESCRIBE_TIMEOUT_MS, "查询 Topic 描述", clusterName);
                            int partitionCount = td.partitions().size();
                            int replicationFactor = td.partitions().isEmpty() ? 0
                                    : td.partitions().get(0).replicas().size();
                            allTopics.add(TopicInfo.builder()
                                    .name(td.name())
                                    .internal(td.isInternal())
                                    .partitions(td.partitions().stream()
                                            .map(p -> TopicInfo.PartitionInfo.builder()
                                                    .partition(p.partition())
                                                    .leader(p.leader() != null ? p.leader().id() : -1)
                                                    .replicas(p.replicas().stream().map(Node::id)
                                                            .collect(Collectors.toList()))
                                                    .isr(p.isr().stream().map(Node::id)
                                                            .collect(Collectors.toList()))
                                                    .build())
                                            .collect(Collectors.toList()))
                                    .build());
                        } catch (AdminCallException ex) {
                            Throwable cause = ex.getCause();
                            if (cause instanceof InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                throw ie;
                            }
                            log.debug("Topic {} 描述超时", entry.getKey());
                            allTopics.add(TopicInfo.builder().name(entry.getKey()).build());
                        }
                    }
                } catch (Exception e) {
                    log.debug("批量 Topic 描述超时: {}", e.getMessage());
                }
            }

            persistTopicRecords(clusterName, allTopics, topicNames, includeInternal);
            return allTopics;
        } catch (AdminCallException e) {
            if (e.getCause() instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("获取 Topic 列表超时/失败: {}", e.getMessage());
            return fallbackTopicsFromDb(clusterName);
        } catch (Exception e) {
            log.warn("获取 Topic 列表失败: {}", e.getMessage());
            return fallbackTopicsFromDb(clusterName);
        }
    }

    /** 从数据库获取 Topic 名称列表（供下拉框使用） */
    public List<String> getTopicNamesFromDb(String clusterName) {
        return topicRecordRepository.findByClusterName(clusterName).stream()
                .map(TopicRecord::getTopicName)
                .collect(Collectors.toList());
    }

    /** Kafka 不可用时回退到数据库缓存（降级留在此调用点）。 */
    private List<TopicInfo> fallbackTopicsFromDb(String clusterName) {
        List<TopicRecord> records = topicRecordRepository.findByClusterName(clusterName);
        return records.stream()
                .map(r -> TopicInfo.builder()
                        .name(r.getTopicName())
                        .internal(r.getIsInternal())
                        .build())
                .collect(Collectors.toList());
    }

    /** 持久化 Topic 列表到 MySQL（upsert，并按实时在线名称集合清理已删除的残留记录） */
    private void persistTopicRecords(String clusterName, List<TopicInfo> topics,
                                     Set<String> liveNames, boolean includeInternal) {
        try {
            for (TopicInfo topic : topics) {
                TopicRecord record = topicRecordRepository
                        .findByClusterNameAndTopicName(clusterName, topic.getName())
                        .orElse(TopicRecord.builder()
                                .clusterName(clusterName)
                                .topicName(topic.getName())
                                .build());
                int partitionCount = topic.getPartitions() != null ? topic.getPartitions().size() : 0;
                int replicationFactor = (partitionCount > 0)
                        ? topic.getPartitions().get(0).getReplicas().size() : 0;
                record.setPartitionCount(partitionCount);
                record.setReplicationFactor(replicationFactor);
                record.setIsInternal(topic.isInternal());
                record.setLastRefreshTime(java.time.LocalDateTime.now());
                topicRecordRepository.save(record);
            }

            List<TopicRecord> existing = topicRecordRepository.findByClusterName(clusterName);
            List<TopicRecord> stale = existing.stream()
                    .filter(r -> !liveNames.contains(r.getTopicName()))
                    .filter(r -> includeInternal || !Boolean.TRUE.equals(r.getIsInternal()))
                    .collect(Collectors.toList());
            if (!stale.isEmpty()) {
                topicRecordRepository.deleteAll(stale);
                log.info("集群 {} 清理已删除 Topic 残留记录 {} 条: {}", clusterName, stale.size(),
                        stale.stream().map(TopicRecord::getTopicName).collect(Collectors.toList()));
            }
        } catch (Exception e) {
            log.warn("持久化 Topic 信息时出错: {}", e.getMessage());
        }
    }

    // ==================== 详情 ====================

    /** 获取 Topic 详细信息；超时 / 失败 / 已删除均返回只有 name 的空 TopicInfo。 */
    public TopicInfo getTopicDetail(String clusterName, String topicName) {
        Admin adminClient = adminService.getAdminClient(clusterName);

        try {
            DescribeTopicsResult describeResult = adminClient.describeTopics(
                    Collections.singletonList(topicName),
                    new DescribeTopicsOptions().timeoutMs((int) DETAIL_TIMEOUT_MS));
            TopicDescription description = adminCall.await(
                    describeResult.topicNameValues().get(topicName),
                    DETAIL_TIMEOUT_MS, "查询 Topic 详情", clusterName);

            List<TopicInfo.PartitionInfo> partitionInfos = description.partitions().stream()
                    .map(partition -> {
                        TopicPartition tp = new TopicPartition(topicName, partition.partition());

                        long earliestOffset = 0L;
                        long latestOffset = 0L;
                        try {
                            Map<TopicPartition, Long> beginningOffsets = adminCall.await(
                                    adminClient.listOffsets(
                                            Collections.singletonMap(tp, OffsetSpec.earliest())).all(),
                                    OFFSET_TIMEOUT_MS, "查询最早位点", clusterName)
                                    .entrySet().stream()
                                    .collect(Collectors.toMap(Map.Entry::getKey,
                                            e -> e.getValue().offset()));
                            earliestOffset = beginningOffsets.getOrDefault(tp, 0L);

                            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                                    adminCall.await(
                                            adminClient.listOffsets(
                                                    Collections.singletonMap(tp, OffsetSpec.latest())).all(),
                                            OFFSET_TIMEOUT_MS, "查询最新位点", clusterName);
                            if (endOffsets.containsKey(tp)) {
                                latestOffset = endOffsets.get(tp).offset();
                            }
                        } catch (AdminCallException e) {
                            if (e.getCause() instanceof InterruptedException) {
                                Thread.currentThread().interrupt();
                            }
                            log.debug("分区 {}-{} offset 获取超时/失败（可能离线）: {}", topicName,
                                    partition.partition(), e.getMessage());
                        } catch (Exception e) {
                            log.debug("分区 {}-{} offset 获取失败: {}", topicName,
                                    partition.partition(), e.getMessage());
                        }

                        return TopicInfo.PartitionInfo.builder()
                                .partition(partition.partition())
                                .leader(partition.leader() != null ? partition.leader().id() : -1)
                                .replicas(partition.replicas().stream().map(Node::id).collect(Collectors.toList()))
                                .isr(partition.isr().stream().map(Node::id).collect(Collectors.toList()))
                                .earliestOffset(earliestOffset)
                                .latestOffset(latestOffset)
                                .build();
                    })
                    .collect(Collectors.toList());

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
            Map<String, String> configs = new HashMap<>();
            try {
                DescribeConfigsResult configResult = adminClient.describeConfigs(
                        Collections.singletonList(resource),
                        new DescribeConfigsOptions().timeoutMs((int) OFFSET_TIMEOUT_MS));
                Config config = adminCall.await(
                        configResult.all(), OFFSET_TIMEOUT_MS, "查询 Topic 配置", clusterName).get(resource);
                if (config != null) {
                    for (ConfigEntry entry : config.entries()) {
                        configs.put(entry.name(), entry.value());
                    }
                }
            } catch (Exception e) {
                log.debug("Topic {} 配置获取失败: {}", topicName, e.getMessage());
            }

            return TopicInfo.builder()
                    .name(topicName)
                    .internal(description.isInternal())
                    .partitions(partitionInfos)
                    .configs(configs)
                    .build();
        } catch (AdminCallException e) {
            if (e.getCause() instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (isUnknownTopic(e)) {
                cleanupDeletedTopic(clusterName, topicName);
                log.warn("Topic {} 已不存在，已清理数据库中的残留记录", topicName);
            } else {
                log.warn("获取 Topic {} 详情超时/失败: {}", topicName, e.getMessage());
            }
            return TopicInfo.builder().name(topicName).build();
        } catch (Exception e) {
            if (isUnknownTopic(e)) {
                cleanupDeletedTopic(clusterName, topicName);
                log.warn("Topic {} 已不存在，已清理数据库中的残留记录", topicName);
            } else {
                log.warn("获取 Topic {} 详情失败: {}", topicName, e.getMessage());
            }
            return TopicInfo.builder().name(topicName).build();
        }
    }

    /** 沿 cause 链判断异常是否为 Topic/分区不存在 */
    private boolean isUnknownTopic(Throwable e) {
        Throwable current = e;
        while (current != null) {
            if (current instanceof UnknownTopicOrPartitionException) {
                return true;
            }
            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return false;
    }

    /** 清理数据库中已删除 Topic 的残留记录（topic_record 与消费量统计配置）。 */
    public void cleanupDeletedTopic(String clusterName, String topicName) {
        try {
            topicRecordRepository.findByClusterNameAndTopicName(clusterName, topicName)
                    .ifPresent(topicRecordRepository::delete);
            statTopicRepository.findByClusterNameAndTopicName(clusterName, topicName)
                    .ifPresent(statTopicRepository::delete);
        } catch (Exception e) {
            log.debug("清理已删除 Topic {} 的数据库残留失败: {}", topicName, e.getMessage());
        }
    }

    // ==================== 配置 ====================

    /** 批量读取多个 Topic 的配置（1 次 describeConfigs） */
    public Map<String, Map<String, String>> getTopicsConfigs(String clusterName, Collection<String> topicNames) {
        Map<String, Map<String, String>> result = new HashMap<>();
        if (topicNames == null || topicNames.isEmpty()) {
            return result;
        }
        Admin adminClient = adminService.getAdminClient(clusterName);
        List<ConfigResource> resources = topicNames.stream()
                .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name))
                .collect(Collectors.toList());
        try {
            Map<ConfigResource, Config> configs = adminCall.await(
                    adminClient.describeConfigs(resources,
                                    new DescribeConfigsOptions().includeSynonyms(false)
                                            .timeoutMs((int) CONFIG_TIMEOUT_MS))
                            .all(),
                    CONFIG_TIMEOUT_MS, "批量查询 Topic 配置", clusterName);
            for (Map.Entry<ConfigResource, Config> e : configs.entrySet()) {
                if (e.getValue() == null) continue;
                Map<String, String> kv = new HashMap<>();
                for (ConfigEntry ce : e.getValue().entries()) {
                    kv.put(ce.name(), ce.value());
                }
                result.put(e.getKey().name(), kv);
            }
        } catch (Exception e) {
            log.debug("批量获取 Topic 配置失败: {}", e.getMessage());
        }
        return result;
    }

    /** 读取 Topic 配置明细（含来源 / 是否默认值 / 只读 / 敏感） */
    public Map<String, Object> getTopicConfigEntries(String clusterName, String topicName) throws Exception {
        Admin adminClient = adminService.getAdminClient(clusterName);
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        Config config = adminCall.await(
                adminClient.describeConfigs(Collections.singletonList(resource),
                                new DescribeConfigsOptions().includeSynonyms(false).timeoutMs(10_000))
                        .all(),
                15_000L, "查询 Topic 配置明细", clusterName).get(resource);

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

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("topic", topicName);
        result.put("entries", entries);
        return result;
    }

    // ==================== 分区位点快照 ====================

    /** 分区快照：副本分布 + 位点范围（由 KCM 写操作共享的 helper 复制而来，保持语义一致） */
    private static class PartitionSnapshot {
        String topic;
        int partition;
        int leader;
        List<Integer> replicas;
        List<Integer> isr;
        long earliestOffset;
        long logEndOffset;
    }

    /**
     * 批量获取若干 Topic 各分区的副本分布与位点范围（3 次 Admin 往返）。
     * <p>与 KCM 中写操作共用的同名 helper 保持一致：这里保留原 {@code get()} 无超时语义，
     * 避免改变运维写操作严格依赖的等待行为；带显式超时的等待均走 AdminCall。
     */
    private List<PartitionSnapshot> describePartitionSnapshots(Admin adminClient,
                                                               Collection<String> topicNames)
            throws ExecutionException, InterruptedException {
        List<PartitionSnapshot> snapshots = new ArrayList<>();
        if (topicNames == null || topicNames.isEmpty()) {
            return snapshots;
        }

        Map<String, TopicDescription> descriptions = adminClient.describeTopics(topicNames)
                .allTopicNames().get();
        Map<TopicPartition, OffsetSpec> earliestSpecs = new LinkedHashMap<>();
        for (TopicDescription desc : descriptions.values()) {
            for (TopicPartitionInfo p : desc.partitions()) {
                PartitionSnapshot s = new PartitionSnapshot();
                s.topic = desc.name();
                s.partition = p.partition();
                s.leader = p.leader() != null ? p.leader().id() : -1;
                s.replicas = p.replicas().stream().map(Node::id).collect(Collectors.toList());
                s.isr = p.isr().stream().map(Node::id).collect(Collectors.toList());
                snapshots.add(s);
                earliestSpecs.put(new TopicPartition(s.topic, s.partition), OffsetSpec.earliest());
            }
        }
        if (snapshots.isEmpty()) {
            return snapshots;
        }

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest =
                adminClient.listOffsets(earliestSpecs).all().get();
        Map<TopicPartition, OffsetSpec> latestSpecs = earliestSpecs.keySet().stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest =
                adminClient.listOffsets(latestSpecs).all().get();

        for (PartitionSnapshot s : snapshots) {
            TopicPartition tp = new TopicPartition(s.topic, s.partition);
            s.earliestOffset = earliest.containsKey(tp) ? earliest.get(tp).offset() : 0L;
            s.logEndOffset = latest.containsKey(tp) ? latest.get(tp).offset() : 0L;
        }
        return snapshots;
    }

    /** Topic 各分区位点快照（起始/最新位点 + 可选消费者组已提交位点与积压） */
    public Map<String, Object> getTopicPartitionOffsets(String clusterName, String topicName, String groupId)
            throws Exception {
        Admin adminClient = adminService.getAdminClient(clusterName);
        List<PartitionSnapshot> snapshots = describePartitionSnapshots(
                adminClient, Collections.singletonList(topicName));
        if (snapshots.isEmpty()) {
            throw new IllegalArgumentException("Topic " + topicName + " 不存在或没有分区");
        }

        Map<TopicPartition, OffsetAndMetadata> committed = Collections.emptyMap();
        if (groupId != null && !groupId.isBlank()) {
            try {
                committed = adminCall.await(
                        adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(),
                        DETAIL_TIMEOUT_MS, "查询消费者组已提交位点", clusterName);
            } catch (Exception e) {
                log.debug("查询消费组 {} 已提交位点失败: {}", groupId, e.getMessage());
            }
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        long totalMessages = 0;
        long totalLag = 0;
        for (PartitionSnapshot s : snapshots) {
            TopicPartition tp = new TopicPartition(s.topic, s.partition);
            long messages = Math.max(0, s.logEndOffset - s.earliestOffset);
            OffsetAndMetadata offsetMeta = committed.get(tp);
            Long committedOffset = offsetMeta == null ? null : offsetMeta.offset();
            Long lag = committedOffset == null ? null : Math.max(0, s.logEndOffset - committedOffset);

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("partition", s.partition);
            row.put("leader", s.leader);
            row.put("replicas", s.replicas);
            row.put("isr", s.isr);
            row.put("earliestOffset", s.earliestOffset);
            row.put("latestOffset", s.logEndOffset);
            row.put("messages", messages);
            row.put("committedOffset", committedOffset);
            row.put("lag", lag);
            rows.add(row);

            totalMessages += messages;
            if (lag != null) {
                totalLag += lag;
            }
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("topic", topicName);
        data.put("group", groupId);
        data.put("partitions", rows);
        data.put("totalMessages", totalMessages);
        data.put("totalLag", totalLag);
        return data;
    }

    // ==================== End Offset（两入口共用） ====================

    /** 获取每个 Topic 的 log end offset 总和（用于计算生产消息速率） */
    public Map<String, Long> getTopicEndOffsets(String clusterName) {
        Map<String, Long> result = new HashMap<>();
        try {
            List<TopicInfo> topics = listTopics(clusterName, false);
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            for (TopicInfo topic : topics) {
                if (topic.getPartitions() == null) continue;
                for (TopicInfo.PartitionInfo p : topic.getPartitions()) {
                    specs.put(new TopicPartition(topic.getName(), p.getPartition()), OffsetSpec.latest());
                }
            }
            return sumEndOffsets(clusterName, specs, ENDOFFSET_TIMEOUT_MS, "查询 Topic end offsets");
        } catch (Exception e) {
            log.debug("获取 Topic end offsets 失败: {}", e.getMessage());
            return result;
        }
    }

    /** 批量获取指定 Topic 各分区 log end offset 之和 */
    public Map<String, Long> getTopicEndOffsetsForTopics(String clusterName, Collection<String> topicNames) {
        Map<String, Long> result = new HashMap<>();
        if (topicNames == null || topicNames.isEmpty()) {
            return result;
        }
        Admin adminClient = adminService.getAdminClient(clusterName);
        try {
            @SuppressWarnings("deprecation")
            Map<String, KafkaFuture<TopicDescription>> futures =
                    adminClient.describeTopics(topicNames).topicNameValues();
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            for (Map.Entry<String, KafkaFuture<TopicDescription>> e : futures.entrySet()) {
                try {
                    TopicDescription td = adminCall.await(
                            e.getValue(), DETAIL_TIMEOUT_MS, "查询 Topic 描述", clusterName);
                    for (TopicPartitionInfo p : td.partitions()) {
                        specs.put(new TopicPartition(e.getKey(), p.partition()), OffsetSpec.latest());
                    }
                } catch (Exception ignored) {
                    // 该 Topic 不存在或查询失败：跳过，不影响其他 Topic
                }
            }
            return sumEndOffsets(clusterName, specs, DETAIL_TIMEOUT_MS, "批量查询 Topic end offsets");
        } catch (Exception e) {
            log.debug("批量获取指定 Topic end offsets 失败: {}", e.getMessage());
            return result;
        }
    }

    /** 两个 public 入口共用的 listOffsets + 按 Topic 汇总：机械等待走 AdminCall，失败降级为空 Map。 */
    private Map<String, Long> sumEndOffsets(String clusterName, Map<TopicPartition, OffsetSpec> specs,
                                            long timeoutMs, String operation) {
        Map<String, Long> result = new HashMap<>();
        if (specs.isEmpty()) {
            return result;
        }
        Admin adminClient = adminService.getAdminClient(clusterName);
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets = adminCall.await(
                adminClient.listOffsets(specs).all(), timeoutMs, operation, clusterName);
        for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e : offsets.entrySet()) {
            result.merge(e.getKey().topic(), e.getValue().offset(), Long::sum);
        }
        return result;
    }

    // ==================== Topic 概览 ====================

    /** Topic 管理页（主从视图）聚合数据：Topic 列表 + 每个 Topic 的订阅情况。 */
    public Map<String, Object> getTopicsOverview(String clusterName) {
        Map<String, Object> result = new HashMap<>();

        List<Map<String, Object>> topicList = new ArrayList<>();
        Map<String, Map<String, Object>> byName = new LinkedHashMap<>();
        try {
            for (TopicInfo t : listTopics(clusterName, false)) {
                int partitionCount = t.getPartitions() != null ? t.getPartitions().size() : 0;
                int replicationFactor = (t.getPartitions() != null && !t.getPartitions().isEmpty())
                        ? t.getPartitions().get(0).getReplicas().size() : 0;
                long totalMessages = 0;
                List<Map<String, Object>> partitions = new ArrayList<>();
                if (t.getPartitions() != null) {
                    for (TopicInfo.PartitionInfo p : t.getPartitions()) {
                        totalMessages += p.getLatestOffset();
                        Map<String, Object> pm = new LinkedHashMap<>();
                        pm.put("partition", p.getPartition());
                        pm.put("leader", p.getLeader());
                        pm.put("replicas", p.getReplicas());
                        pm.put("isr", p.getIsr());
                        pm.put("earliestOffset", p.getEarliestOffset());
                        pm.put("latestOffset", p.getLatestOffset());
                        partitions.add(pm);
                    }
                }
                Map<String, Object> tm = new LinkedHashMap<>();
                tm.put("name", t.getName());
                tm.put("internal", t.isInternal());
                tm.put("partitionCount", partitionCount);
                tm.put("replicationFactor", replicationFactor);
                tm.put("totalMessages", totalMessages);
                tm.put("partitions", partitions);
                tm.put("consumerGroupCount", 0);
                tm.put("totalLag", 0L);
                tm.put("consumers", new ArrayList<Map<String, Object>>());
                topicList.add(tm);
                byName.put(t.getName(), tm);
            }
        } catch (Exception e) {
            log.debug("Topic 概览获取 Topic 列表失败: {}", e.getMessage());
        }

        int groupCount = 0;
        int linkCount = 0;
        long globalLag = 0;
        try {
            List<ConsumerGroupInfo> groupList = consumerGroupModule.listConsumerGroupsWithOffsets(clusterName);
            groupCount = groupList.size();
            for (ConsumerGroupInfo g : groupList) {
                if (g.getOffsets() == null || g.getOffsets().isEmpty()) continue;
                Map<String, List<ConsumerGroupInfo.TopicOffsetInfo>> byTopic = new LinkedHashMap<>();
                for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
                    byTopic.computeIfAbsent(o.getTopic(), k -> new ArrayList<>()).add(o);
                }
                for (Map.Entry<String, List<ConsumerGroupInfo.TopicOffsetInfo>> entry : byTopic.entrySet()) {
                    Map<String, Object> owner = byName.get(entry.getKey());
                    if (owner == null) continue;

                    long tTotal = 0, tCommitted = 0, tLag = 0;
                    List<Integer> partitions = new ArrayList<>();
                    for (ConsumerGroupInfo.TopicOffsetInfo o : entry.getValue()) {
                        tTotal += o.getLogEndOffset();
                        tCommitted += o.getCurrentOffset();
                        tLag += o.getLag();
                        partitions.add(o.getPartition());
                    }
                    Collections.sort(partitions);
                    linkCount++;
                    globalLag += tLag;

                    @SuppressWarnings("unchecked")
                    List<Map<String, Object>> consumers = (List<Map<String, Object>>) owner.get("consumers");
                    Map<String, Object> c = new LinkedHashMap<>();
                    c.put("groupId", g.getGroupId());
                    c.put("state", g.getState());
                    c.put("memberCount", g.getMembers() != null ? g.getMembers().size() : 0);
                    c.put("partitionCount", partitions.size());
                    c.put("partitions", partitions);
                    c.put("totalOffset", tTotal);
                    c.put("committedOffset", tCommitted);
                    c.put("lag", tLag);
                    consumers.add(c);

                    owner.put("consumerGroupCount", consumers.size());
                    owner.put("totalLag", ((Number) owner.get("totalLag")).longValue() + tLag);
                }
            }
        } catch (Exception e) {
            log.debug("Topic 概览获取消费者组失败: {}", e.getMessage());
        }

        int subscribed = 0;
        for (Map<String, Object> t : topicList) {
            if (((Number) t.get("consumerGroupCount")).intValue() > 0) subscribed++;
        }
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("topicCount", topicList.size());
        stats.put("subscribedCount", subscribed);
        stats.put("unsubscribedCount", topicList.size() - subscribed);
        stats.put("groupCount", groupCount);
        stats.put("linkCount", linkCount);
        stats.put("totalLag", globalLag);

        result.put("topics", topicList);
        result.put("stats", stats);
        return result;
    }
}
