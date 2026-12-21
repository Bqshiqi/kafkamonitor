package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.BrokerInfo;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.MessageInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.TopicRecord;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.service.admin.ConsumerGroupModule;
import cn.com.cintel.kafkamonitor.service.admin.TelemetryModule;
import cn.com.cintel.kafkamonitor.service.admin.TopicModule;
import cn.com.cintel.kafkamonitor.repository.ConsumerStatTopicRepository;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

@Service
public class KafkaClusterManager {

    private static final Logger log = LoggerFactory.getLogger(KafkaClusterManager.class);

    /** 节点探测超时（毫秒）：单次 describeCluster 的上限，避免离线节点导致请求长时间阻塞 */
    private static final long BROKER_PROBE_TIMEOUT_MS = 3000L;

    /** 集群 ID 缓存（集群 ID 创建后不变，供总览页展示，避免实时查询） */
    private final Map<String, String> clusterIdCache = new ConcurrentHashMap<>();

    /** 集群 ID 实时查询的超时（毫秒）：仅在缓存未命中时使用，不能拖慢总览页 */
    private static final long CLUSTER_ID_QUERY_TIMEOUT_MS = 2000L;

    /** 集群 ID 查询失败后的冷却窗口（毫秒）：页面每 30 秒刷新一次，避免反复阻塞请求线程 */
    private static final long CLUSTER_ID_COOLDOWN_MS = 60_000L;

    /** 集群 ID 查询失败的冷却截止时间（key: 集群名） */
    private final Map<String, Long> clusterIdMissUntil = new ConcurrentHashMap<>();

    /** 当前判定为不可达的集群：连接状态切换时只打印一次日志，避免每轮采集刷屏 */
    private final Set<String> unreachableClusters = ConcurrentHashMap.newKeySet();

    /** facade 依赖的读取模块；写操作仍在本类内实现，保持原语义 */
    private final KafkaAdminService adminService;
    private final ConsumerGroupModule consumerGroupModule;
    private final TelemetryModule telemetryModule;
    private final TopicModule topicModule;
    private final BrokerNodeRepository brokerNodeRepository;
    private final TopicRecordRepository topicRecordRepository;
    private final ConsumerStatTopicRepository statTopicRepository;
    private final MetricsSnapshotRepository metricsSnapshotRepository;
    private final KafkaMessageService messageService;

    public KafkaClusterManager(KafkaAdminService adminService,
                               ConsumerGroupModule consumerGroupModule,
                               TelemetryModule telemetryModule,
                               TopicModule topicModule,
                               BrokerNodeRepository brokerNodeRepository,
                               TopicRecordRepository topicRecordRepository,
                               ConsumerStatTopicRepository statTopicRepository,
                               MetricsSnapshotRepository metricsSnapshotRepository,
                               KafkaMessageService messageService) {
        this.adminService = adminService;
        this.consumerGroupModule = consumerGroupModule;
        this.telemetryModule = telemetryModule;
        this.topicModule = topicModule;
        this.brokerNodeRepository = brokerNodeRepository;
        this.topicRecordRepository = topicRecordRepository;
        this.statTopicRepository = statTopicRepository;
        this.metricsSnapshotRepository = metricsSnapshotRepository;
        this.messageService = messageService;
    }

    /** 集群连接配置变更后失效集群 ID 相关缓存；改名时旧名与新名一并清理。 */
    @EventListener
    public void onClusterConfigChanged(ClusterConfigChangedEvent event) {
        clearClusterIdCache(event.getClusterName());
        String oldName = event.getOldClusterName();
        if (oldName != null && !oldName.equals(event.getClusterName())) {
            clearClusterIdCache(oldName);
        }
    }

    private void clearClusterIdCache(String clusterName) {
        clusterIdCache.remove(clusterName);
        clusterIdMissUntil.remove(clusterName);
    }

    /**
     * 获取集群节点列表（含在线状态、控制器标识）。
     *
     * <p>性能与健壮性约定（修复「节点重启后页面加载慢 / 恢复后仍显示离线」）：
     * <ul>
     *   <li>只发起 1 次带显式超时的 {@code describeCluster}，不再逐 Broker 探测、也不再遍历 Topic
     *       副本，避免离线节点导致请求阻塞数十秒；</li>
     *   <li>在线状态直接以集群元数据中的节点集合为准（在册=在线，不在册=离线）；</li>
     *   <li>探测失败（连接失败 / 超时 / 元数据为空）时，把该集群全部已知节点置为离线，
     *       且仅在状态切换时打印一次告警；</li>
     *   <li>状态计算完成后立即落库，避免后续步骤异常导致状态未更新。</li>
     * </ul>
     */
    public List<BrokerInfo> getBrokers(String clusterName) throws ExecutionException, InterruptedException {
        // 1. 一次 describeCluster（带显式超时）；失败则降级为「沿用数据库上次状态」
        Set<Integer> onlineIds = new LinkedHashSet<>();
        Map<Integer, Node> onlineNodeMap = new LinkedHashMap<>();
        int controllerId = -1;
        boolean probeOk = false;
        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            DescribeClusterResult result = adminClient.describeCluster(
                    new DescribeClusterOptions().timeoutMs((int) BROKER_PROBE_TIMEOUT_MS));
            Node controllerNode = result.controller().get(BROKER_PROBE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            controllerId = (controllerNode != null) ? controllerNode.id() : -1;
            Collection<Node> clusterNodes = result.nodes().get(BROKER_PROBE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            for (Node node : clusterNodes) {
                onlineIds.add(node.id());
                onlineNodeMap.put(node.id(), node);
            }
            probeOk = true;
            if (unreachableClusters.remove(clusterName)) {
                log.info("集群 {} 已恢复可达，节点状态将重新置为在线", clusterName);
            }
        } catch (Exception e) {
            // 仅在「在线 → 不可达」切换时告警一次，后续采集轮次降为 debug，避免刷屏
            if (unreachableClusters.add(clusterName)) {
                log.warn("集群 {} 不可达，全部 Broker 已置为离线: {}", clusterName, e.getMessage());
            } else {
                log.debug("集群 {} 仍不可达: {}", clusterName, e.getMessage());
            }
        }

        // 2. 从数据库加载已知节点
        List<BrokerNode> dbNodes = brokerNodeRepository.findByClusterName(clusterName);
        Map<Integer, BrokerNode> dbNodeMap = new LinkedHashMap<>();
        for (BrokerNode dbn : dbNodes) {
            dbNodeMap.put(dbn.getBrokerId(), dbn);
        }

        // 3. 合并节点 ID：数据库已知节点 ∪ 集群在线节点
        Set<Integer> allIds = new LinkedHashSet<>();
        allIds.addAll(dbNodeMap.keySet());
        allIds.addAll(onlineIds);

        // 4. 判定状态并构建结果
        List<BrokerInfo> brokers = new ArrayList<>();
        List<BrokerNode> toSave = new ArrayList<>();

        for (Integer brokerId : allIds) {
            BrokerNode dbNode = dbNodeMap.get(brokerId);
            Node onlineNode = onlineNodeMap.get(brokerId);

            String status;
            if (probeOk) {
                status = (onlineNode != null) ? "online" : "offline";
            } else {
                // 集群不可达：全部节点置为离线；恢复后由下一次探测重新置为在线
                status = "offline";
            }

            boolean isController = probeOk && brokerId == controllerId;

            // host/port/rack：在线优先取实时元数据，离线或探测失败保留数据库值
            String host;
            int port;
            String rack;
            if (onlineNode != null) {
                host = onlineNode.host();
                port = onlineNode.port();
                rack = onlineNode.rack();
            } else if (dbNode != null) {
                host = dbNode.getHost();
                port = dbNode.getPort();
                rack = dbNode.getRack();
            } else {
                host = "unknown";
                port = -1;
                rack = null;
            }

            brokers.add(BrokerInfo.builder()
                    .id(brokerId)
                    .host(host)
                    .port(port)
                    .rack(rack)
                    .status(status)
                    .controller(isController)
                    .build());

            toSave.add(buildNodeToSave(clusterName, brokerId, host, port, rack, status, isController, dbNode));
        }

        // 5. 立即持久化状态（不再等到方法末尾，避免中途异常导致状态丢失）
        persistBrokerNodes(clusterName, toSave);

        return brokers;
    }

    /**
     * 构建待保存的 BrokerNode（不在线的只更新状态）
     */
    private BrokerNode buildNodeToSave(String clusterName, int brokerId, String host,
                                        int port, String rack, String status,
                                        boolean isController, BrokerNode existing) {
        if (existing != null) {
            if ("online".equals(status)) {
                // 在线：更新全部字段
                existing.setHost(host);
                existing.setPort(port);
                existing.setRack(rack);
                existing.setStatus(status);
                existing.setIsController(isController);
                existing.setLastCheckTime(java.time.LocalDateTime.now());
            } else {
                // 离线：只更新状态和时间，保留原有 host/port
                existing.setStatus(status);
                existing.setIsController(isController);
                existing.setLastCheckTime(java.time.LocalDateTime.now());
            }
            return existing;
        } else {
            return BrokerNode.builder()
                    .clusterName(clusterName)
                    .brokerId(brokerId)
                    .host(host)
                    .port(port)
                    .rack(rack)
                    .status(status)
                    .isController(isController)
                    .lastCheckTime(java.time.LocalDateTime.now())
                    .build();
        }
    }

    /**
     * 批量持久化节点信息
     */
    private void persistBrokerNodes(String clusterName, List<BrokerNode> nodes) {
        try {
            brokerNodeRepository.saveAll(nodes);
        } catch (Exception e) {
            log.warn("持久化 Broker 节点信息时出错: {}", e.getMessage());
        }
    }
    
    /**
     * 获取缓存的集群 ID（由健康采集 / 健康接口填充；未就绪返回 null，不产生实时请求）。
     * 供总览页展示，避免每次请求都实时查询集群元数据。
     */
    public String getCachedClusterId(String clusterName) {
        return clusterIdCache.get(clusterName);
    }

    /**
     * 获取集群 ID（缓存优先，未命中时按需实时查询一次）。
     *
     * <p>缓存原先只由 5 分钟一次的健康采集填充，导致应用重启后总览页的「集群 ID」
     * 最长 5 分钟显示不出来（前端会隐藏该卡片，栅格随之重排）。这里补上懒加载：
     * 未命中时用 2 秒超时查一次并写入缓存；失败进入 60 秒冷却，避免刷新时反复阻塞。
     *
     * @return 集群 ID；查询失败或超时返回 null
     */
    public String getClusterId(String clusterName) {
        String cached = clusterIdCache.get(clusterName);
        if (cached != null) return cached;

        long nowMs = System.currentTimeMillis();
        Long missUntil = clusterIdMissUntil.get(clusterName);
        if (missUntil != null && missUntil > nowMs) return null;

        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            String cid = adminClient.describeCluster().clusterId().get(CLUSTER_ID_QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (cid != null && !cid.isBlank()) {
                clusterIdCache.put(clusterName, cid);
                clusterIdMissUntil.remove(clusterName);
                return cid;
            }
        } catch (Exception e) {
            log.debug("获取集群 {} ID 失败: {}", clusterName, e.getMessage());
        }
        clusterIdMissUntil.put(clusterName, nowMs + CLUSTER_ID_COOLDOWN_MS);
        return null;
    }

    // ==================== 监控图表数据 ====================

    /**
     * 获取集群监控概览（节点状态分布、Topic 统计）
     */
    public Map<String, Object> getMonitorOverview(String clusterName) {
        Map<String, Object> data = new HashMap<>();
        // 节点状态
        List<BrokerNode> brokerNodes = brokerNodeRepository.findByClusterName(clusterName);
        long onlineCount = brokerNodes.stream().filter(n -> "online".equals(n.getStatus())).count();
        long offlineCount = brokerNodes.size() - onlineCount;

        Map<String, Long> brokerStatus = new HashMap<>();
        brokerStatus.put("online", onlineCount);
        brokerStatus.put("offline", offlineCount);
        data.put("brokerStatus", brokerStatus);

        // Topic 分区排行（从数据库取 Top 10）
        List<TopicRecord> topicRecords = topicRecordRepository.findByClusterName(clusterName);
        List<Map<String, Object>> topicPartitions = topicRecords.stream()
                .filter(t -> !Boolean.TRUE.equals(t.getIsInternal()))
                .sorted((a, b) -> Integer.compare(
                        b.getPartitionCount() != null ? b.getPartitionCount() : 0,
                        a.getPartitionCount() != null ? a.getPartitionCount() : 0))
                .limit(10)
                .map(t -> {
                    Map<String, Object> m = new HashMap<>();
                    m.put("name", t.getTopicName());
                    m.put("partitions", t.getPartitionCount());
                    m.put("replicationFactor", t.getReplicationFactor());
                    return m;
                })
                .collect(Collectors.toList());
        data.put("topicPartitions", topicPartitions);

        // 概览统计
        data.put("topicCount", topicRecords.size());
        data.put("brokerCount", brokerNodes.size());
        return data;
    }

    /** 获取集群分区级健康指标（委托 telemetry module；结果带 30s TTL 缓存）。 */
    public Map<String, Object> getClusterHealth(String clusterName) {
        Map<String, Object> data = telemetryModule.getClusterHealth(clusterName);
        // 健康采集曾顺带填充集群 ID 缓存，保持该副作用但不让 module 依赖 facade 的缓存
        Object cid = data.get("clusterId");
        if (cid instanceof String s && !s.isBlank()) {
            clusterIdCache.put(clusterName, s);
        }
        return data;
    }

    /** 获取集群日志目录磁盘使用率（委托 telemetry module；5min TTL 缓存）。 */
    public Double getDiskUsagePercent(String clusterName) {
        return telemetryModule.getDiskUsagePercent(clusterName);
    }

    /** 获取副本不足 / 离线分区明细（委托 telemetry module；30s TTL 缓存）。 */
    public List<Map<String, Object>> getPartitionIssues(String clusterName) {
        return telemetryModule.getPartitionIssues(clusterName);
    }

    /**
     * 获取消费者组 Lag 数据（供柱状图 / WebSocket 推送）
     * 基于 {@link #listConsumerGroupsWithOffsets} 的批量查询实现，避免逐组往返。
     */
    public List<Map<String, Object>> getConsumerLagForChart(String clusterName) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (ConsumerGroupInfo g : consumerGroupModule.listConsumerGroupsWithOffsets(clusterName)) {
            long totalLag = 0;
            if (g.getOffsets() != null) {
                for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
                    totalLag += o.getLag();
                }
            }
            Map<String, Object> m = new HashMap<>();
            m.put("groupId", g.getGroupId());
            m.put("state", g.getState());
            m.put("totalLag", totalLag);
            m.put("memberCount", g.getMembers() != null ? g.getMembers().size() : 0);
            result.add(m);
        }
        return result;
    }

    /** 获取时间序列指标数据（折线图用），委托 telemetry module。 */
    public Map<String, Object> getTimeSeriesMetrics(String clusterName, String type, int hours) {
        return telemetryModule.getTimeSeriesMetrics(clusterName, type, hours);
    }

    /** 获取多指标时序数据并构建统一时间轴，委托 telemetry module。 */
    public Map<String, Object> getMultiTimeSeriesMetrics(String clusterName, List<String> types, int hours) {
        return telemetryModule.getMultiTimeSeriesMetrics(clusterName, types, hours);
    }
    
    /** 获取所有 Topic 列表（含分区数、副本因子），委托 topic module。 */
    public List<TopicInfo> listTopics(String clusterName, boolean includeInternal) {
        return topicModule.listTopics(clusterName, includeInternal);
    }

    /** 从数据库获取 Topic 名称列表（供下拉框使用），委托 topic module。 */
    public List<String> getTopicNamesFromDb(String clusterName) {
        return topicModule.getTopicNamesFromDb(clusterName);
    }

    /** 获取 Topic 详细信息，委托 topic module。 */
    public TopicInfo getTopicDetail(String clusterName, String topicName) {
        return topicModule.getTopicDetail(clusterName, topicName);
    }
    
    /**
     * 创建Topic
     */
    public void createTopic(String clusterName, String topicName, int partitions, short replicationFactor, 
                           Map<String, String> configs) throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        
        NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
        if (configs != null && !configs.isEmpty()) {
            newTopic.configs(configs);
        }
        
        CreateTopicsResult result = adminClient.createTopics(Collections.singletonList(newTopic));
        result.all().get(); // Wait for completion
    }
    
    /**
     * 批量创建Topic
     */
    public void createTopicsBatch(String clusterName, List<Map<String, Object>> topics) 
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        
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
        
        CreateTopicsResult result = adminClient.createTopics(newTopics);
        result.all().get();
    }
    
    /**
     * 删除Topic
     */
    public void deleteTopic(String clusterName, String topicName) 
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        DeleteTopicsResult result = adminClient.deleteTopics(Collections.singletonList(topicName));
        result.all().get();
        topicModule.cleanupDeletedTopic(clusterName, topicName);
    }
    
    /**
     * 增加分区
     */
    public void increasePartitions(String clusterName, String topicName, int newPartitionCount) 
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);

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
        
        CreatePartitionsResult result = adminClient.createPartitions(newPartitionsMap);
        result.all().get();
    }
    
    /**
     * 更新Broker配置
     */
    public void updateBrokerConfig(String clusterName, int brokerId, Map<String, String> configs) 
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        
        ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
        List<AlterConfigOp> alterConfigOps = configs.entrySet().stream()
                .map(entry -> new AlterConfigOp(
                        new ConfigEntry(entry.getKey(), entry.getValue()),
                        AlterConfigOp.OpType.SET
                ))
                .collect(Collectors.toList());
        
        Map<ConfigResource, Collection<AlterConfigOp>> operations = Collections.singletonMap(resource, alterConfigOps);
        AlterConfigsResult result = adminClient.incrementalAlterConfigs(operations);
        result.all().get();
    }

    // ==================== Topic 配置编辑（incrementalAlterConfigs） ====================

    /**
     * 批量读取多个 Topic 的配置（1 次 describeConfigs）。
     *
     * <p>供巡检的配置级检查使用：原实现逐个 Topic 调 {@link #getTopicDetail}，
     * 50 个 Topic 会产生 100+ 次往返；此处合并为一次请求。
     *
     * @param topicNames 待读取的 Topic 名称
     * @return topicName → (配置项 → 值)；读取失败的 Topic 不会出现在结果中
     */
    public Map<String, Map<String, String>> getTopicsConfigs(String clusterName, Collection<String> topicNames) {
        return topicModule.getTopicsConfigs(clusterName, topicNames);
    }

    /**
     * 读取 Topic 配置明细（含来源 / 是否默认值 / 只读 / 敏感），供配置编辑弹窗使用。
     */
    public Map<String, Object> getTopicConfigEntries(String clusterName, String topicName) throws Exception {
        return topicModule.getTopicConfigEntries(clusterName, topicName);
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

        adminService.getAdminClient(clusterName).incrementalAlterConfigs(operations)
                .all().get(15, TimeUnit.SECONDS);
        log.info("批量修改 Topic 配置: cluster={} topics={} configs={}",
                clusterName, operations.keySet().size(), effective.keySet());
        return operations.size();
    }

    // ==================== 分区位点快照（消费量统计 → 按分区拆解） ====================

    /**
     * Topic 各分区位点快照：起始/最新位点 +（可选）指定消费者组在该分区的已提交位点与积压。
     * <p>三次 Admin 往返（describeTopics + 两次 listOffsets），消费者组位点一次批量取。
     */
    public Map<String, Object> getTopicPartitionOffsets(String clusterName, String topicName, String groupId)
            throws Exception {
        return topicModule.getTopicPartitionOffsets(clusterName, topicName, groupId);
    }

    // ==================== 运维操作：位点重置 / 消息截断 / 消费组删除 / 副本与 Leader ====================

    /** 分区快照：副本分布 + 位点范围（截断消息、副本重分配共用） */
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
     * 批量获取若干 Topic 各分区的副本分布与位点范围。
     * <p>仅 3 次 Admin 往返（describeTopics + 两次 listOffsets），避免逐分区查询的 N+1。
     */
    private List<PartitionSnapshot> describePartitionSnapshots(Admin adminClient, Collection<String> topicNames)
            throws ExecutionException, InterruptedException {
        List<PartitionSnapshot> snapshots = new ArrayList<>();
        if (topicNames == null || topicNames.isEmpty()) {
            return snapshots;
        }

        Map<String, TopicDescription> descriptions = adminClient.describeTopics(topicNames).allTopicNames().get();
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

        // 3. 计算每个分区的目标位点
        Map<TopicPartition, OffsetAndMetadata> newOffsets = new LinkedHashMap<>();
        List<Map<String, Object>> rows = new ArrayList<>();
        long totalNewLag = 0L;
        for (TopicPartition tp : targets) {
            long currentOffset = committed.get(tp).offset();
            long earliestOffset = earliest.containsKey(tp) ? earliest.get(tp).offset() : 0L;
            long logEnd = latest.containsKey(tp) ? latest.get(tp).offset() : 0L;

            long targetOffset;
            String note = "";
            switch (mode) {
                case "EARLIEST" -> targetOffset = earliestOffset;
                case "OFFSET" -> {
                    targetOffset = Math.max(earliestOffset, Math.min(offsetValue, logEnd));
                    if (targetOffset != offsetValue) note = "已收敛到 [earliest, logEnd] 区间";
                }
                case "TIMESTAMP" -> {
                    long tsOffset = byTime.containsKey(tp) ? byTime.get(tp).offset() : -1L;
                    if (tsOffset < 0) {
                        targetOffset = earliestOffset;
                        note = "该时间之后无消息，回退到最早位点";
                    } else {
                        targetOffset = tsOffset;
                    }
                }
                default -> targetOffset = logEnd; // LATEST
            }
            long newLag = Math.max(0L, logEnd - targetOffset);
            totalNewLag += newLag;
            newOffsets.put(tp, new OffsetAndMetadata(targetOffset));

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", tp.topic());
            row.put("partition", tp.partition());
            row.put("currentOffset", currentOffset);
            row.put("targetOffset", targetOffset);
            row.put("earliestOffset", earliestOffset);
            row.put("logEndOffset", logEnd);
            row.put("currentLag", Math.max(0L, logEnd - currentOffset));
            row.put("newLag", newLag);
            if (!note.isEmpty()) row.put("note", note);
            rows.add(row);
        }

        // 4. 执行（组内必须无活跃成员）
        if (!preview) {
            ConsumerGroupDescription desc = adminClient.describeConsumerGroups(Collections.singletonList(groupId))
                    .describedGroups().get(groupId).get();
            int memberCount = desc.members() != null ? desc.members().size() : 0;
            if (memberCount > 0) {
                throw new IllegalArgumentException("消费组仍有 " + memberCount
                        + " 个活跃成员，请先停止所有消费者实例后再重置位点");
            }
            adminClient.alterConsumerGroupOffsets(groupId, newOffsets).all().get();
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

    /**
     * 删除消费者组。Kafka 仅允许删除没有活跃成员的组。
     */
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
        adminClient.deleteConsumerGroups(Collections.singletonList(groupId)).all().get();
        consumerGroupModule.invalidateCache(clusterName);
        log.info("已删除消费组: {}/{}", clusterName, groupId);
    }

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

        List<PartitionSnapshot> snapshots = describePartitionSnapshots(adminClient, Collections.singletonList(topicName));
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
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> byTime = new HashMap<>();
        if (keepLastN == null && "TIMESTAMP".equals(mode)) {
            Map<TopicPartition, OffsetSpec> specs = new LinkedHashMap<>();
            for (PartitionSnapshot s : snapshots) {
                specs.put(new TopicPartition(topicName, s.partition), OffsetSpec.forTimestamp(timestamp));
            }
            byTime = adminClient.listOffsets(specs).all().get();
        }

        Map<TopicPartition, RecordsToDelete> deleteMap = new LinkedHashMap<>();
        List<Map<String, Object>> rows = new ArrayList<>();
        long totalWillDelete = 0L;
        for (PartitionSnapshot s : snapshots) {
            TopicPartition tp = new TopicPartition(topicName, s.partition);
            long earliestOffset = s.earliestOffset;
            long logEnd = s.logEndOffset;
            Long targetOffset = null;
            String note = "";

            if (keepLastN != null) {
                targetOffset = Math.max(earliestOffset, logEnd - keepLastN);
            } else if ("TIMESTAMP".equals(mode)) {
                long off = byTime.containsKey(tp) ? byTime.get(tp).offset() : -1L;
                if (off < 0) {
                    note = "该时间之后无消息，跳过";
                } else {
                    targetOffset = off;
                }
            } else {
                targetOffset = manualOffsets.get(s.partition);
                if (targetOffset == null) {
                    note = "未指定位点，跳过";
                }
            }

            long willDelete = 0L;
            if (targetOffset != null) {
                long clamped = Math.max(earliestOffset, Math.min(targetOffset, logEnd));
                if (clamped != targetOffset) {
                    note = "已收敛到 [earliest, logEnd] 区间";
                }
                willDelete = clamped - earliestOffset;
                if (willDelete > 0) {
                    deleteMap.put(tp, RecordsToDelete.beforeOffset(clamped));
                    totalWillDelete += willDelete;
                    targetOffset = clamped;
                } else if (note.isEmpty()) {
                    note = "无数据可截断";
                }
            }

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("partition", s.partition);
            row.put("leader", s.leader);
            row.put("earliestOffset", earliestOffset);
            row.put("logEndOffset", logEnd);
            row.put("targetOffset", targetOffset);
            row.put("willDelete", willDelete);
            if (!note.isEmpty()) row.put("note", note);
            rows.add(row);
        }

        if (!preview) {
            if (deleteMap.isEmpty()) {
                throw new IllegalArgumentException("没有可截断的数据（目标位点未超过当前最早位点）");
            }
            adminClient.deleteRecords(deleteMap).all().get();
            log.info("已截断 Topic {} 消息: mode={}, 分区数={}, 删除条数≈{}", topicName, mode, deleteMap.size(), totalWillDelete);
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("topic", topicName);
        data.put("mode", keepLastN != null ? "KEEP_LAST_N" : mode);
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
     * {@link #listPartitionReassignments(String)} 查看进度。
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
                    if (new HashSet<>(replicas).size() != replicas.size()) {
                        throw new IllegalArgumentException(tp + " 的副本列表存在重复 Broker");
                    }
                    List<Integer> unknown = replicas.stream().filter(id -> !brokerIds.contains(id)).collect(Collectors.toList());
                    if (!unknown.isEmpty()) {
                        throw new IllegalArgumentException(tp + " 指定的 Broker " + unknown + " 不在集群节点列表中");
                    }
                    plans.put(tp, Optional.of(new NewPartitionReassignment(replicas)));
                    rows.add(reassignRow(tp, null, replicas, true));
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
            for (PartitionSnapshot s : describePartitionSnapshots(adminClient, topics)) {
                TopicPartition tp = new TopicPartition(s.topic, s.partition);
                if (inProgress.contains(tp)) {
                    skipped++;
                    continue;
                }
                int rf = Math.min(Math.max(s.replicas.size(), 1), brokerIds.size());
                int startIdx = s.partition % brokerIds.size();
                List<Integer> newReplicas = new ArrayList<>();
                for (int i = 0; i < rf; i++) {
                    newReplicas.add(brokerIds.get((startIdx + i) % brokerIds.size()));
                }
                if (newReplicas.equals(s.replicas)) {
                    unchanged++;
                    continue;
                }
                plans.put(tp, Optional.of(new NewPartitionReassignment(newReplicas)));
                rows.add(reassignRow(tp, s.replicas, newReplicas, true));
            }
        }

        if (!preview) {
            if (plans.isEmpty()) {
                throw new IllegalArgumentException("没有需要调整的分区（副本分布已均衡，或分区正在重分配中）");
            }
            adminClient.alterPartitionReassignments(plans).all().get();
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

    private Map<String, Object> reassignRow(TopicPartition tp, List<Integer> currentReplicas,
                                            List<Integer> newReplicas, boolean changed) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("topic", tp.topic());
        row.put("partition", tp.partition());
        row.put("currentReplicas", currentReplicas);
        row.put("newReplicas", newReplicas);
        row.put("changed", changed);
        return row;
    }

    /**
     * 查询进行中的副本重分配任务（异步任务进度）。
     */
    public List<Map<String, Object>> listPartitionReassignments(String clusterName)
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        Map<TopicPartition, PartitionReassignment> reassignments =
                adminClient.listPartitionReassignments().reassignments().get();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map.Entry<TopicPartition, PartitionReassignment> e : reassignments.entrySet()) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", e.getKey().topic());
            row.put("partition", e.getKey().partition());
            row.put("replicas", e.getValue().replicas());
            row.put("addingReplicas", e.getValue().addingReplicas());
            row.put("removingReplicas", e.getValue().removingReplicas());
            rows.add(row);
        }
        return rows;
    }

    /**
     * Leader 选举。
     * <p>PREFERRED（优选，推荐）：把 Leader 切回首选副本，不指定分区时作用于全集群，不丢数据；
     * UNCLEAN（强制）：必须明确指定分区，可能丢数据（首选副本不在 ISR 时强制切主）。
     */
    public Map<String, Object> electLeaders(String clusterName, Map<String, Object> request)
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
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
            adminClient.electLeaders(unclean ? ElectionType.UNCLEAN : ElectionType.PREFERRED,
                    partitions.isEmpty() ? null : partitions).all().get();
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
    private String rootMessage(Throwable t) {
        Throwable c = t;
        while (c.getCause() != null) {
            c = c.getCause();
        }
        return c.getMessage() != null ? c.getMessage() : String.valueOf(t.getMessage());
    }

    private Long toLong(Object value) {
        if (value == null) return null;
        if (value instanceof Number n) return n.longValue();
        try {
            return Long.parseLong(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private List<Integer> toIntList(Object value) {
        List<Integer> list = new ArrayList<>();
        if (value instanceof List<?> l) {
            for (Object o : l) {
                Long n = toLong(o);
                if (n != null) list.add(n.intValue());
            }
        }
        return list;
    }

    private List<String> toStringList(Object value) {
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

    /**
     * 获取所有消费者组
     * <p>
     * 性能要点（无消费者 / Broker 不可达时页面不再长时间等待）：
     * <ul>
     *   <li>查询超时 2s 快速失败（原 5s）</li>
     *   <li>成功结果缓存 10s：同一页面多次调用、图表/定时任务并发查询复用同一份数据</li>
     *   <li>失败后熔断 60s：窗口内直接抛错（调用方立即降级为空列表），不再等待超时</li>
     * </ul>
     */
    public List<ConsumerGroupInfo> listConsumerGroups(String clusterName)
            throws ExecutionException, InterruptedException {
        return consumerGroupModule.listConsumerGroups(clusterName);
    }

    /**
     * 获取消费者组列表并附带成员数。
     * <p>通过一次批量 {@code describeConsumerGroups} 填充成员数，
     * 替代前端逐组请求详情（N+1），显著加快「消费者」页加载。
     */
    public List<ConsumerGroupInfo> listConsumerGroupsWithMemberCount(String clusterName)
            throws ExecutionException, InterruptedException {
        return consumerGroupModule.listConsumerGroupsWithMemberCount(clusterName);
    }
    
    /**
     * 获取消费者组详情
     */
    public ConsumerGroupInfo getConsumerGroupDetail(String clusterName, String groupId)
            throws ExecutionException, InterruptedException {
        return consumerGroupModule.getConsumerGroupDetail(clusterName, groupId);
    }

    /**
     * 获取消费者组统计信息（消息总量、已提交量、积压量、Topic/分区/成员数）
     */
    public Map<String, Object> getConsumerGroupStats(String clusterName, String groupId)
            throws ExecutionException, InterruptedException {
        ConsumerGroupInfo detail = getConsumerGroupDetail(clusterName, groupId);

        long totalMessages = 0;
        long totalCommitted = 0;
        long totalLag = 0;
        int partitionCount = 0;
        Set<String> topics = new LinkedHashSet<>();

        if (detail.getOffsets() != null) {
            for (ConsumerGroupInfo.TopicOffsetInfo o : detail.getOffsets()) {
                totalMessages += o.getLogEndOffset();
                totalCommitted += o.getCurrentOffset();
                totalLag += o.getLag();
                topics.add(o.getTopic());
                partitionCount++;
            }
        }

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("groupId", groupId);
        stats.put("state", detail.getState());
        stats.put("protocol", detail.getProtocol());
        stats.put("totalMessages", totalMessages);
        stats.put("totalCommitted", totalCommitted);
        stats.put("totalLag", totalLag);
        stats.put("topicCount", topics.size());
        stats.put("partitionCount", partitionCount);
        stats.put("memberCount", detail.getMembers() != null ? detail.getMembers().size() : 0);
        return stats;
    }

    /**
     * 获取消费者组重平衡概览（状态、成员数、分配分区数、总 Lag）
     * 供重平衡监控页列表使用
     */
    public List<Map<String, Object>> getConsumerGroupRebalanceSummary(String clusterName) {
        List<Map<String, Object>> result = new ArrayList<>();
        try {
            for (ConsumerGroupInfo g : consumerGroupModule.listConsumerGroupsWithOffsets(clusterName)) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("groupId", g.getGroupId());
                m.put("state", g.getState());
                int memberCount = g.getMembers() != null ? g.getMembers().size() : 0;
                m.put("memberCount", memberCount);
                int assignmentCount = 0;
                if (g.getMembers() != null) {
                    for (ConsumerGroupInfo.MemberInfo mi : g.getMembers()) {
                        assignmentCount += mi.getAssignments() != null ? mi.getAssignments().size() : 0;
                    }
                }
                m.put("assignmentCount", assignmentCount);
                long totalLag = 0;
                if (g.getOffsets() != null) {
                    for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) totalLag += o.getLag();
                }
                m.put("totalLag", totalLag);
                result.add(m);
            }
        } catch (Exception e) {
            log.debug("获取消费者组重平衡概览失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 批量获取消费者组的 Lag 明细（含状态、成员数、各 topic-partition 的 offset 与 Lag）。
     * <p>
     * 仅需 3 次 Admin 往返（批量组描述 + 批量提交位点 + 批量最新位点），
     * 替代逐组调用 {@link #getConsumerGroupDetail} 造成的 N+1 往返，供拓扑图与定时采集复用。
     */
    public List<ConsumerGroupInfo> listConsumerGroupsWithOffsets(String clusterName) {
        return consumerGroupModule.listConsumerGroupsWithOffsets(clusterName);
    }

    // ==================== 性能监控 ====================

    /**
     * 获取集群性能指标（实时）
     * 使用 Admin 内置 metrics 获取连接和请求性能数据
     */
    public Map<String, Object> getPerformanceMetrics(String clusterName) {
        return telemetryModule.getPerformanceMetrics(clusterName);
    }

    // ==================== 消息速率统计（offset 差值法） ====================

    /**
     * 获取每个 Topic 的 log end offset 总和（用于计算生产消息速率）
     * @return Map<topicName, 所有分区 end offset 之和>
     */
    public Map<String, Long> getTopicEndOffsets(String clusterName) {
        return topicModule.getTopicEndOffsets(clusterName);
    }

    /**
     * 批量获取指定 Topic 各分区 log end offset 之和（1 次 describeTopics + 1 次 listOffsets）。
     * <p>相比 {@link #getTopicEndOffsets(String)} 会遍历全部 Topic，本方法只针对传入的 Topic 拉取，
     * 适合"只统计白名单 Topic"的场景。
     *
     * @return Map&lt;topicName, 所有分区 end offset 之和&gt;
     */
    public Map<String, Long> getTopicEndOffsetsForTopics(String clusterName, Collection<String> topicNames) {
        return topicModule.getTopicEndOffsetsForTopics(clusterName, topicNames);
    }

    /**
     * 获取每个消费者组的 committed offset 总和（用于计算消费消息速率）
     * @return Map<groupId, 所有分区 committed offset 之和>
     */
    public Map<String, Long> getGroupCommittedOffsets(String clusterName) {
        return consumerGroupModule.getGroupCommittedOffsets(clusterName);
    }

    // ==================== Topic 生产者监控 ====================

    /**
     * Topic 生产者监控概览：各 Topic 的消息总量与生产速率（条/分钟），委托 telemetry module。
     */
    public Map<String, Object> getProducerOverview(String clusterName, int minutes) {
        return telemetryModule.getProducerOverview(clusterName, minutes);
    }

    /**
     * 获取指定 Topic 的活跃生产者状态（Admin.describeProducers），委托 telemetry module。
     * <p>
     * 注意：生产者 ID 由 broker 为「幂等 / 事务」生产者分配，未开启幂等的生产者不会上报，
     * 因此结果可能为空。
     */
    public Map<String, Object> getTopicProducers(String clusterName, String topic) {
        return telemetryModule.getTopicProducers(clusterName, topic);
    }

    // ==================== Topic / 消费者组 拓扑 ====================

    /**
     * 构建 Topic ↔ 消费者组 拓扑关系（供拓扑图展示）
     * <p>
     * 返回结构：
     * - topics: 每个 Topic 的分区数与总偏移量（所有分区 log end offset 之和）
     * - groups: 每个消费者组消费的分区、总偏移量、已消费偏移量、未消费偏移量（Lag），
     *           并按所消费的 Topic 细分
     * - links:  Topic → 消费者组 的连线（含分区列表、总/已消费/未消费偏移量）
     */
    public Map<String, Object> getTopology(String clusterName) {
        Map<String, Object> result = new HashMap<>();

        // 1. Topic 节点
        List<Map<String, Object>> topicNodes = new ArrayList<>();
        try {
            List<TopicInfo> topicList = topicModule.listTopics(clusterName, false);
            for (TopicInfo t : topicList) {
                long totalOffset = 0;
                int partitionCount = 0;
                if (t.getPartitions() != null) {
                    partitionCount = t.getPartitions().size();
                    for (TopicInfo.PartitionInfo p : t.getPartitions()) {
                        totalOffset += p.getLatestOffset();
                    }
                }
                Map<String, Object> node = new LinkedHashMap<>();
                node.put("name", t.getName());
                node.put("internal", t.isInternal());
                node.put("partitionCount", partitionCount);
                node.put("totalOffset", totalOffset);
                topicNodes.add(node);
            }
        } catch (Exception e) {
            log.debug("拓扑图获取 Topic 失败: {}", e.getMessage());
        }

        // 2. 消费者组节点 + 连线
        List<Map<String, Object>> groupNodes = new ArrayList<>();
        List<Map<String, Object>> links = new ArrayList<>();
        long globalLag = 0;

        try {
            // 批量查询（3 次往返）替代逐组 getConsumerGroupDetail，避免 N+1 造成的页面加载缓慢
            List<ConsumerGroupInfo> groupList = consumerGroupModule.listConsumerGroupsWithOffsets(clusterName);
            for (ConsumerGroupInfo g : groupList) {
                try {
                    ConsumerGroupInfo detail = g;

                    // 按 Topic 聚合 offset 信息
                    Map<String, List<ConsumerGroupInfo.TopicOffsetInfo>> byTopic = new LinkedHashMap<>();
                    if (detail.getOffsets() != null) {
                        for (ConsumerGroupInfo.TopicOffsetInfo o : detail.getOffsets()) {
                            byTopic.computeIfAbsent(o.getTopic(), k -> new ArrayList<>()).add(o);
                        }
                    }

                    long groupTotal = 0;
                    long groupCommitted = 0;
                    long groupLag = 0;
                    int groupPartitions = 0;
                    List<Map<String, Object>> topicDetails = new ArrayList<>();

                    for (Map.Entry<String, List<ConsumerGroupInfo.TopicOffsetInfo>> entry : byTopic.entrySet()) {
                        long tTotal = 0, tCommitted = 0, tLag = 0;
                        List<Integer> partitions = new ArrayList<>();
                        for (ConsumerGroupInfo.TopicOffsetInfo o : entry.getValue()) {
                            tTotal += o.getLogEndOffset();
                            tCommitted += o.getCurrentOffset();
                            tLag += o.getLag();
                            partitions.add(o.getPartition());
                        }
                        Collections.sort(partitions);

                        groupTotal += tTotal;
                        groupCommitted += tCommitted;
                        groupLag += tLag;
                        groupPartitions += partitions.size();

                        Map<String, Object> td = new LinkedHashMap<>();
                        td.put("topic", entry.getKey());
                        td.put("partitions", partitions);
                        td.put("partitionCount", partitions.size());
                        td.put("totalOffset", tTotal);
                        td.put("committedOffset", tCommitted);
                        td.put("lag", tLag);
                        topicDetails.add(td);

                        // 连线：Topic → 消费者组
                        Map<String, Object> link = new LinkedHashMap<>();
                        link.put("topic", entry.getKey());
                        link.put("group", g.getGroupId());
                        link.put("partitions", partitions);
                        link.put("partitionCount", partitions.size());
                        link.put("totalOffset", tTotal);
                        link.put("committedOffset", tCommitted);
                        link.put("lag", tLag);
                        links.add(link);
                    }

                    Map<String, Object> gn = new LinkedHashMap<>();
                    gn.put("groupId", g.getGroupId());
                    gn.put("state", detail.getState());
                    gn.put("protocol", detail.getProtocol());
                    gn.put("memberCount", detail.getMembers() != null ? detail.getMembers().size() : 0);
                    gn.put("topicCount", topicDetails.size());
                    gn.put("partitionCount", groupPartitions);
                    gn.put("totalOffset", groupTotal);
                    gn.put("committedOffset", groupCommitted);
                    gn.put("lag", groupLag);
                    gn.put("topics", topicDetails);
                    groupNodes.add(gn);

                    globalLag += groupLag;
                } catch (Exception e) {
                    log.debug("拓扑图构建消费者组 {} 失败: {}", g.getGroupId(), e.getMessage());
                }
            }
        } catch (Exception e) {
            log.debug("拓扑图获取消费者组失败: {}", e.getMessage());
        }

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("topicCount", topicNodes.size());
        stats.put("groupCount", groupNodes.size());
        stats.put("linkCount", links.size());
        stats.put("totalLag", globalLag);

        result.put("topics", topicNodes);
        result.put("groups", groupNodes);
        result.put("links", links);
        result.put("stats", stats);
        return result;
    }

    /**
     * Topic 管理页（主从视图）聚合数据：一次返回 Topic 列表 + 每个 Topic 的订阅情况。
     * <p>
     * 返回结构：
     * - topics: 名称/内部标识/分区数/副本数/消息总量/分区明细 + consumerGroupCount/totalLag/consumers
     * - stats:  Topic 数、已订阅/未订阅数、消费者组数、订阅关系数、总积压
     * <p>
     * 与 getTopology 共用 listTopics + listConsumerGroupsWithOffsets 两次批量调用，避免前端拉两份数据再聚合。
     */
    public Map<String, Object> getTopicsOverview(String clusterName) {
        return topicModule.getTopicsOverview(clusterName);
    }

    // ==================== 消息导出 ====================

    /**
     * 导出指定 Topic 的消息为扁平 Map 列表（供 CSV/JSON 导出）
     */
    public List<Map<String, Object>> exportMessages(String clusterName, String topic, int maxMessages) {
        List<MessageInfo> messages = messageService.consumeMessages(
                clusterName, topic, "export-consumer-" + System.currentTimeMillis(), maxMessages, 5000);
        List<Map<String, Object>> result = new ArrayList<>();
        for (MessageInfo m : messages) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", m.getTopic());
            row.put("partition", m.getPartition());
            row.put("offset", m.getOffset());
            row.put("key", m.getKey() != null ? m.getKey() : "");
            row.put("value", m.getValue() != null ? m.getValue() : "");
            row.put("headers", m.getHeaders() != null ? m.getHeaders().toString() : "");
            row.put("timestamp", m.getTimestamp() != null ? m.getTimestamp() : "");
            result.add(row);
        }
        return result;
    }
}
