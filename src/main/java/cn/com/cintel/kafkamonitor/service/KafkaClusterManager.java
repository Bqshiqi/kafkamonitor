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

    /** 时序图时间刻度格式 HH:mm:ss */
    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss");

    /** 时序图单个指标最多返回的序列数（按峰值取 Top N，避免序列过多拖慢前端渲染） */
    private static final int MAX_TIME_SERIES = 12;
    /** 时序图最多返回的时间点数（超出则按桶降采样，保留峰值特征） */
    private static final int MAX_TIME_POINTS = 360;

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
    /** 时序数据缓存有效期（毫秒）：指标每分钟才采集一次，短缓存可显著加快重复加载与刷新 */
    private static final long TIME_SERIES_CACHE_MS = 30_000L;

    /** 消费者组列表查询超时（毫秒）：无消费者 / Broker 不可达时快速失败，页面不必等 5s */
    private static final int GROUP_LIST_TIMEOUT_MS = 2000;
    /** 消费者组列表成功结果缓存（毫秒）：页面多次调用、图表与定时任务并发查询复用 */
    private static final long GROUP_LIST_CACHE_MS = 10_000L;
    /** 消费者组列表查询失败后的熔断窗口（毫秒）：窗口内直接抛错，调用方立即降级为空 */
    private static final long GROUP_LIST_COOLDOWN_MS = 60_000L;

    /** 消费者组列表快照（成功结果或失败熔断标记；error 非空表示熔断中） */
    private final Map<String, GroupListSnapshot> groupListSnapshots = new ConcurrentHashMap<>();

    private record GroupListSnapshot(List<ConsumerGroupInfo> groups, long expireAt, String error) {}

    /** 时序数据缓存（key: 集群|指标类型|小时数） */
    private final Map<String, CachedTimeSeries> timeSeriesCache = new ConcurrentHashMap<>();

    /** 时序缓存最大条目数，超出后先清理过期项 */
    private static final int MAX_TIME_SERIES_CACHE_ENTRIES = 200;

    /** 分区级健康 / 分区问题结果缓存有效期（毫秒）：describeTopics 开销大，短缓存避免健康页反复阻塞请求线程 */
    private static final long CLUSTER_HEALTH_CACHE_MS = 30_000L;

    /** 集群健康指标缓存（key: 集群名） */
    private final Map<String, CachedValue<Map<String, Object>>> clusterHealthCache = new ConcurrentHashMap<>();

    /** 分区问题明细缓存（key: 集群名） */
    private final Map<String, CachedValue<List<Map<String, Object>>>> partitionIssuesCache = new ConcurrentHashMap<>();

    /** 磁盘使用率缓存有效期（毫秒）：describeLogDirs 较重，指标采集每 30 秒一次，按 5 分钟结果复用 */
    private static final long DISK_USAGE_CACHE_MS = 300_000L;

    /** 磁盘使用率缓存（key: 集群名，百分比） */
    private final Map<String, CachedValue<Double>> diskUsageCache = new ConcurrentHashMap<>();

    /** 通用 TTL 缓存条目 */
    private static class CachedValue<T> {
        final T data;
        final long expireAt;
        CachedValue(T data, long expireAt) {
            this.data = data;
            this.expireAt = expireAt;
        }
    }

    /** 时序数据缓存条目 */
    private static class CachedTimeSeries {
        final Map<String, Object> data;
        final long expireAt;

        CachedTimeSeries(Map<String, Object> data, long expireAt) {
            this.data = data;
            this.expireAt = expireAt;
        }
    }
    
    private final KafkaAdminService adminService;
    private final BrokerNodeRepository brokerNodeRepository;
    private final TopicRecordRepository topicRecordRepository;
    private final ConsumerStatTopicRepository statTopicRepository;
    private final MetricsSnapshotRepository metricsSnapshotRepository;
    private final KafkaMessageService messageService;

    public KafkaClusterManager(KafkaAdminService adminService,
                               BrokerNodeRepository brokerNodeRepository,
                               TopicRecordRepository topicRecordRepository,
                               ConsumerStatTopicRepository statTopicRepository,
                               MetricsSnapshotRepository metricsSnapshotRepository,
                               KafkaMessageService messageService) {
        this.adminService = adminService;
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

    /**
     * 获取集群分区级健康指标（含副本/ISR/离线分区/控制器/Leader分布）。
     * <p>结果带 30s TTL 缓存：方法内部会全量 describeTopics，开销较大，
     * 健康页刷新与定时采集重复调用时直接命中缓存，避免阻塞请求线程。
     */
    public Map<String, Object> getClusterHealth(String clusterName) {
        long nowMs = System.currentTimeMillis();
        CachedValue<Map<String, Object>> cached = clusterHealthCache.get(clusterName);
        if (cached != null && cached.expireAt > nowMs) {
            return cached.data;
        }
        Map<String, Object> data = computeClusterHealth(clusterName);
        // 仅缓存成功结果：失败时下次调用立即重试，避免把异常状态缓存住
        if (Boolean.TRUE.equals(data.get("success"))) {
            clusterHealthCache.put(clusterName, new CachedValue<>(data, nowMs + CLUSTER_HEALTH_CACHE_MS));
        }
        return data;
    }

    /**
     * 获取集群 Kafka 日志目录所在磁盘的使用率（取所有 Broker、所有日志目录中的最高值）。
     *
     * <p>通过 {@code Admin#describeLogDirs} 读取每个日志目录的 totalBytes / usableBytes，
     * 使用率 = (total − usable) / total × 100。统计范围是 Kafka 数据目录所在分区，不含整机其他磁盘；
     * 无权限、Broker 版本过低或调用异常时返回 null，由调用方按「采集失败」处理。
     *
     * @return 使用率百分比（0~100，保留 1 位小数）；null 表示未获取到
     */
    public Double getDiskUsagePercent(String clusterName) {
        long nowMs = System.currentTimeMillis();
        CachedValue<Double> cached = diskUsageCache.get(clusterName);
        if (cached != null && cached.expireAt > nowMs) {
            return cached.data;
        }
        Double pct = computeDiskUsagePercent(clusterName);
        if (pct != null) {
            diskUsageCache.put(clusterName, new CachedValue<>(pct, nowMs + DISK_USAGE_CACHE_MS));
        }
        return pct;
    }

    /** 实际计算磁盘使用率（无缓存） */
    private Double computeDiskUsagePercent(String clusterName) {
        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            Collection<Node> nodes = adminClient.describeCluster().nodes().get(10, TimeUnit.SECONDS);
            if (nodes == null || nodes.isEmpty()) return null;
            List<Integer> brokerIds = nodes.stream().map(Node::id).collect(Collectors.toList());
            Map<Integer, Map<String, LogDirDescription>> all =
                    adminClient.describeLogDirs(brokerIds).allDescriptions().get(10, TimeUnit.SECONDS);
            if (all == null || all.isEmpty()) return null;

            double max = -1;
            for (Map<String, LogDirDescription> dirs : all.values()) {
                if (dirs == null) continue;
                for (LogDirDescription d : dirs.values()) {
                    if (d == null || d.totalBytes().isEmpty() || d.usableBytes().isEmpty()) continue;
                    long total = d.totalBytes().getAsLong();
                    long usable = d.usableBytes().getAsLong();
                    if (total <= 0 || usable < 0) continue;
                    max = Math.max(max, (total - usable) * 100.0 / total);
                }
            }
            return max < 0 ? null : Math.round(max * 10.0) / 10.0;
        } catch (Exception e) {
            log.debug("获取集群 {} 磁盘使用率失败: {}", clusterName, e.getMessage());
            return null;
        }
    }

    /** 实际计算集群分区级健康指标（无缓存） */
    private Map<String, Object> computeClusterHealth(String clusterName) {
        Map<String, Object> data = new LinkedHashMap<>();
        Admin adminClient;
        try {
            adminClient = adminService.getAdminClient(clusterName);
        } catch (Exception e) {
            data.put("success", false);
            data.put("error", e.getMessage());
            return data;
        }
        try {
            DescribeClusterResult clusterResult = adminClient.describeCluster();
            Node controller = clusterResult.controller().get(10, TimeUnit.SECONDS);
            data.put("controllerId", controller != null ? controller.id() : -1);
            data.put("controllerHost", controller != null ? (controller.host() + ":" + controller.port()) : "unknown");
            try {
                String cid = clusterResult.clusterId().get(10, TimeUnit.SECONDS);
                data.put("clusterId", cid);
                if (cid != null) {
                    clusterIdCache.put(clusterName, cid);
                }
            } catch (Exception ignore) {
                data.put("clusterId", null);
            }

            Collection<String> topicNames = adminClient.listTopics().names().get(10, TimeUnit.SECONDS);
            DescribeTopicsResult dtr = adminClient.describeTopics(topicNames);

            int totalPartitions = 0;
            int totalReplicas = 0;
            int inSyncReplicas = 0;
            int underReplicatedPartitions = 0;
            int offlinePartitions = 0;
            Map<Integer, Integer> leaderDistribution = new LinkedHashMap<>();

            for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : dtr.topicNameValues().entrySet()) {
                TopicDescription td;
                try {
                    td = entry.getValue().get(10, TimeUnit.SECONDS);
                } catch (Exception ex) {
                    continue;
                }
                for (TopicPartitionInfo p : td.partitions()) {
                    totalPartitions++;
                    int repSize = p.replicas() != null ? p.replicas().size() : 0;
                    int isrSize = p.isr() != null ? p.isr().size() : 0;
                    totalReplicas += repSize;
                    inSyncReplicas += isrSize;
                    if (repSize > isrSize) underReplicatedPartitions++;
                    boolean offline = p.leader() == null || p.leader().id() == -1;
                    if (offline) offlinePartitions++;
                    if (p.leader() != null && p.leader().id() != -1) {
                        leaderDistribution.merge(p.leader().id(), 1, Integer::sum);
                    }
                }
            }

            data.put("totalPartitions", totalPartitions);
            data.put("totalReplicas", totalReplicas);
            data.put("inSyncReplicas", inSyncReplicas);
            data.put("underReplicatedPartitions", underReplicatedPartitions);
            data.put("offlinePartitions", offlinePartitions);
            data.put("leaderDistribution", leaderDistribution);
            data.put("success", true);
            return data;
        } catch (Exception e) {
            data.put("success", false);
            data.put("error", e.getMessage());
            return data;
        }
    }

    /**
     * 获取存在副本不足 / 离线分区的 Topic 明细（供健康页表格展示）。
     * <p>与 {@link #getClusterHealth(String)} 共享同样的 30s TTL 缓存策略，避免健康页重复全量 describeTopics。
     */
    public List<Map<String, Object>> getPartitionIssues(String clusterName) {
        long nowMs = System.currentTimeMillis();
        CachedValue<List<Map<String, Object>>> cached = partitionIssuesCache.get(clusterName);
        if (cached != null && cached.expireAt > nowMs) {
            return cached.data;
        }
        List<Map<String, Object>> result = computePartitionIssues(clusterName);
        partitionIssuesCache.put(clusterName, new CachedValue<>(result, nowMs + CLUSTER_HEALTH_CACHE_MS));
        return result;
    }

    /** 实际计算分区问题明细（无缓存） */
    private List<Map<String, Object>> computePartitionIssues(String clusterName) {
        List<Map<String, Object>> result = new ArrayList<>();
        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            Collection<String> topicNames = adminClient.listTopics().names().get(10, TimeUnit.SECONDS);
            DescribeTopicsResult dtr = adminClient.describeTopics(topicNames);
            for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : dtr.topicNameValues().entrySet()) {
                TopicDescription td;
                try {
                    td = entry.getValue().get(10, TimeUnit.SECONDS);
                } catch (Exception ex) {
                    continue;
                }
                for (TopicPartitionInfo p : td.partitions()) {
                    int repSize = p.replicas() != null ? p.replicas().size() : 0;
                    int isrSize = p.isr() != null ? p.isr().size() : 0;
                    boolean offline = p.leader() == null || p.leader().id() == -1;
                    boolean underReplicated = repSize > isrSize;
                    if (underReplicated || offline) {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("topic", td.name());
                        m.put("partition", p.partition());
                        m.put("leader", (p.leader() != null && p.leader().id() != -1) ? p.leader().id() : -1);
                        m.put("replicas", p.replicas() != null ? p.replicas().stream().map(Node::id).collect(Collectors.toList()) : Collections.emptyList());
                        m.put("isr", p.isr() != null ? p.isr().stream().map(Node::id).collect(Collectors.toList()) : Collections.emptyList());
                        m.put("underReplicated", underReplicated);
                        m.put("offline", offline);
                        result.add(m);
                    }
                }
            }
        } catch (Exception e) {
            log.debug("获取分区问题明细失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 获取消费者组 Lag 数据（供柱状图 / WebSocket 推送）
     * 基于 {@link #listConsumerGroupsWithOffsets} 的批量查询实现，避免逐组往返。
     */
    public List<Map<String, Object>> getConsumerLagForChart(String clusterName) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (ConsumerGroupInfo g : listConsumerGroupsWithOffsets(clusterName)) {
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

    /**
     * 获取时间序列指标数据（折线图用）
     * 返回 { times: [HH:mm:ss 统一时间轴], metrics: [所有 metricKey], datasets: [{label, times, values}] }
     */
    public Map<String, Object> getTimeSeriesMetrics(String clusterName, String type, int hours) {
        String cacheKey = clusterName + "|" + type + "|" + Math.min(hours, 24);
        long nowMs = System.currentTimeMillis();
        CachedTimeSeries cached = timeSeriesCache.get(cacheKey);
        if (cached != null && cached.expireAt > nowMs) {
            return cached.data;
        }

        Map<String, Object> result = new HashMap<>();
        LocalDateTime end = LocalDateTime.now();
        LocalDateTime start = end.minusHours(Math.min(hours, 24));

        List<MetricsSnapshot> snapshots = metricsSnapshotRepository
                .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
                        clusterName, type, start, end);

        // 按 metric_key 分组；同时构建统一时间轴（查询结果已按 recorded_at 升序，去重即为刻度）
        Map<String, List<Object[]>> groupedByKey = new LinkedHashMap<>();
        LinkedHashSet<String> axisSet = new LinkedHashSet<>();
        for (MetricsSnapshot s : snapshots) {
            String label = formatMetricTime(s.getRecordedAt());
            axisSet.add(label);
            groupedByKey.computeIfAbsent(s.getMetricKey(), k -> new ArrayList<>())
                    .add(new Object[]{label, toDouble(s.getMetricValue())});
        }

        List<Map<String, Object>> datasets = new ArrayList<>();
        for (Map.Entry<String, List<Object[]>> entry : groupedByKey.entrySet()) {
            Map<String, Object> ds = new HashMap<>();
            ds.put("label", entry.getKey());
            List<String> times = new ArrayList<>();
            List<Double> values = new ArrayList<>();
            for (Object[] point : entry.getValue()) {
                times.add((String) point[0]);
                values.add((Double) point[1]);
            }
            ds.put("times", times);
            ds.put("values", values);
            datasets.add(ds);
        }

        result.put("times", new ArrayList<>(axisSet));
        // metrics 直接由分组结果得出，省去一次 DISTINCT 查询
        result.put("metrics", new ArrayList<>(groupedByKey.keySet()));
        result.put("datasets", datasets);

        putTimeSeriesCache(cacheKey, new CachedTimeSeries(result, nowMs + TIME_SERIES_CACHE_MS));
        return result;
    }

    /**
     * 获取多个指标类型的时序数据，并构建统一时间轴，保证多个图表 x 轴完全一致。
     * 返回 { times: [HH:mm:ss...], series: { 指标类型: [{label, values}] } }
     * 各序列已按 times 对齐，未采样的时间点为 null。
     */
    public Map<String, Object> getMultiTimeSeriesMetrics(String clusterName, List<String> types, int hours) {
        String cacheKey = clusterName + "|" + String.join(",", types) + "|" + Math.min(hours, 24);
        long nowMs = System.currentTimeMillis();
        CachedTimeSeries cached = timeSeriesCache.get(cacheKey);
        if (cached != null && cached.expireAt > nowMs) {
            return cached.data;
        }

        Map<String, Object> data = buildMultiTimeSeries(clusterName, types, hours);
        putTimeSeriesCache(cacheKey, new CachedTimeSeries(data, nowMs + TIME_SERIES_CACHE_MS));
        return data;
    }

    /** 写入时序缓存：超限时先清理过期项，避免整表清空造成缓存抖动 */
    private void putTimeSeriesCache(String cacheKey, CachedTimeSeries entry) {
        if (timeSeriesCache.size() > MAX_TIME_SERIES_CACHE_ENTRIES) {
            long now = System.currentTimeMillis();
            timeSeriesCache.entrySet().removeIf(e -> e.getValue().expireAt <= now);
        }
        if (timeSeriesCache.size() > MAX_TIME_SERIES_CACHE_ENTRIES) {
            timeSeriesCache.clear(); // 极端情况才整体清空，避免内存无界增长
        }
        timeSeriesCache.put(cacheKey, entry);
    }

    private Map<String, Object> buildMultiTimeSeries(String clusterName, List<String> types, int hours) {
        LocalDateTime end = LocalDateTime.now();
        LocalDateTime start = end.minusHours(Math.min(hours, 24));

        // 1. 按类型查询，同时收集所有采样时间
        Map<String, List<MetricsSnapshot>> byType = new LinkedHashMap<>();
        Set<LocalDateTime> timeSet = new TreeSet<>();
        for (String type : types) {
            List<MetricsSnapshot> snapshots = metricsSnapshotRepository
                    .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
                            clusterName, type, start, end);
            byType.put(type, snapshots);
            for (MetricsSnapshot s : snapshots) {
                if (s.getRecordedAt() != null) {
                    timeSet.add(s.getRecordedAt());
                }
            }
        }

        // 2. 统一时间轴（TreeSet 按真实时间升序，跨零点也正确）
        List<LocalDateTime> slots = new ArrayList<>(timeSet);
        Map<LocalDateTime, Integer> slotIndex = new HashMap<>();
        List<String> axis = new ArrayList<>(slots.size());
        for (int i = 0; i < slots.size(); i++) {
            slotIndex.put(slots.get(i), i);
            axis.add(formatMetricTime(slots.get(i)));
        }

        // 3. 时间轴降采样：点数过多时按桶聚合（各图共用同一降采样步长，保证 x 轴一致）
        int step = slots.size() > MAX_TIME_POINTS
                ? (int) Math.ceil(slots.size() / (double) MAX_TIME_POINTS) : 1;
        List<String> finalAxis = step <= 1 ? axis : downsampleAxis(axis, step);

        Map<String, Object> series = new LinkedHashMap<>();
        Map<String, Object> truncated = new LinkedHashMap<>();
        for (String type : types) {
            // 3.1 各序列按统一时间轴对齐（无采样的位置为 null）
            Map<String, Double[]> aligned = new LinkedHashMap<>();
            for (MetricsSnapshot s : byType.getOrDefault(type, Collections.emptyList())) {
                Integer idx = slotIndex.get(s.getRecordedAt());
                if (idx == null) {
                    continue;
                }
                Double[] arr = aligned.computeIfAbsent(s.getMetricKey(), k -> new Double[slots.size()]);
                arr[idx] = toDouble(s.getMetricValue());
            }

            // 3.2 序列过多时按峰值取 Top N，避免前端渲染大量折线
            List<String> keys = new ArrayList<>(aligned.keySet());
            if (keys.size() > MAX_TIME_SERIES) {
                keys.sort((a, b) -> Double.compare(peakOf(aligned.get(b)), peakOf(aligned.get(a))));
                keys = new ArrayList<>(keys.subList(0, MAX_TIME_SERIES));
                truncated.put(type, true);
            } else {
                truncated.put(type, false);
            }

            // 3.3 构造数据集
            List<Map<String, Object>> datasets = new ArrayList<>();
            for (String key : keys) {
                Double[] arr = aligned.get(key);
                List<Double> values = step <= 1 ? Arrays.asList(arr) : downsampleValues(arr, step);
                Map<String, Object> ds = new LinkedHashMap<>();
                ds.put("label", key);
                ds.put("values", values);
                datasets.add(ds);
            }
            series.put(type, datasets);
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("times", finalAxis);
        result.put("series", series);
        result.put("truncated", truncated);
        result.put("step", step);
        return result;
    }

    /** 序列峰值（用于 Top N 排序） */
    private double peakOf(Double[] values) {
        double max = 0;
        if (values != null) {
            for (Double v : values) {
                if (v != null && v > max) {
                    max = v;
                }
            }
        }
        return max;
    }

    /** 按桶降采样时间轴，取每个桶的最后一个时间点作为刻度 */
    private List<String> downsampleAxis(List<String> axis, int step) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < axis.size(); i += step) {
            out.add(axis.get(Math.min(i + step, axis.size()) - 1));
        }
        return out;
    }

    /** 按桶降采样序列值，取桶内最大值以保留峰值；整桶无采样则为 null */
    private List<Double> downsampleValues(Double[] values, int step) {
        List<Double> out = new ArrayList<>();
        for (int i = 0; i < values.length; i += step) {
            int endIdx = Math.min(i + step, values.length);
            Double bucketMax = null;
            for (int j = i; j < endIdx; j++) {
                Double v = values[j];
                if (v != null && (bucketMax == null || v > bucketMax)) {
                    bucketMax = v;
                }
            }
            out.add(bucketMax);
        }
        return out;
    }

    /**
     * 安全格式化采集时间。
     * 注意：LocalDateTime.toString() 在秒为 0 时会省略秒（如 2026-09-15T15:49），
     * 直接 substring 会导致越界异常，故统一使用 DateTimeFormatter。
     */
    private String formatMetricTime(LocalDateTime time) {
        return time == null ? "" : time.format(TIME_FORMATTER);
    }

    private double toDouble(Object value) {
        if (!(value instanceof Number)) {
            return 0.0;
        }
        double d = ((Number) value).doubleValue();
        // 保留 2 位小数，减小 JSON 体积
        return Math.round(d * 100.0) / 100.0;
    }
    
    /**
     * 获取所有Topic列表（含分区数、副本因子），并持久化到 MySQL
     */
    public List<TopicInfo> listTopics(String clusterName, boolean includeInternal) {
        Admin adminClient = adminService.getAdminClient(clusterName);
        ListTopicsOptions options = new ListTopicsOptions();
        options.listInternal(includeInternal);
        options.timeoutMs(10000);

        try {
            ListTopicsResult result = adminClient.listTopics(options);
            Set<String> topicNames = result.names().get(10, TimeUnit.SECONDS);

            if (topicNames.isEmpty()) {
                persistTopicRecords(clusterName, Collections.emptyList(), topicNames, includeInternal);
                return Collections.emptyList();
            }

            // 批量获取 Topic 描述（分区数 + 副本因子 + 是否内部）
            List<String> nameList = new ArrayList<>(topicNames);
            int batchSize = 50;
            List<TopicInfo> allTopics = new ArrayList<>();

            for (int i = 0; i < nameList.size(); i += batchSize) {
                int end = Math.min(i + batchSize, nameList.size());
                List<String> batch = nameList.subList(i, end);
                try {
                    DescribeTopicsResult describeResult = adminClient.describeTopics(batch,
                            new DescribeTopicsOptions().timeoutMs(10000));
                    @SuppressWarnings("deprecation")
                    Map<String, KafkaFuture<TopicDescription>> futureMap = describeResult.topicNameValues();
                    for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : futureMap.entrySet()) {
                        try {
                            TopicDescription td = entry.getValue().get(5, TimeUnit.SECONDS);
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
                        } catch (TimeoutException e) {
                            log.debug("Topic {} 描述超时", entry.getKey());
                            allTopics.add(TopicInfo.builder().name(entry.getKey()).build());
                        }
                    }
                } catch (Exception e) {
                    log.debug("批量 Topic 描述超时: {}", e.getMessage());
                }
            }

            // 持久化到 MySQL
            persistTopicRecords(clusterName, allTopics, topicNames, includeInternal);

            return allTopics;
        } catch (TimeoutException e) {
            log.warn("获取 Topic 列表超时: {}", e.getMessage());
            return fallbackTopicsFromDb(clusterName);
        } catch (Exception e) {
            log.warn("获取 Topic 列表失败: {}", e.getMessage());
            return fallbackTopicsFromDb(clusterName);
        }
    }

    /**
     * 从数据库获取 Topic 名称列表（供下拉框使用）
     */
    public List<String> getTopicNamesFromDb(String clusterName) {
        return topicRecordRepository.findByClusterName(clusterName).stream()
                .map(tr -> tr.getTopicName())
                .collect(Collectors.toList());
    }

    /**
     * Kafka 不可用时回退到数据库缓存
     */
    private List<TopicInfo> fallbackTopicsFromDb(String clusterName) {
        List<TopicRecord> records = topicRecordRepository.findByClusterName(clusterName);
        return records.stream()
                .map(r -> TopicInfo.builder()
                        .name(r.getTopicName())
                        .internal(r.getIsInternal())
                        .build())
                .collect(Collectors.toList());
    }

    /**
     * 持久化 Topic 列表到 MySQL（upsert，并按实时在线名称集合清理已删除的残留记录）
     */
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

            // 以 Kafka 返回的权威名称集合为准，清理已不存在的 Topic 残留记录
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
    
    /**
     * 获取Topic详细信息
     */
    public TopicInfo getTopicDetail(String clusterName, String topicName) {
        Admin adminClient = adminService.getAdminClient(clusterName);
        int timeoutSec = 10;
        
        try {
            // 获取分区信息
            DescribeTopicsResult describeResult = adminClient.describeTopics(
                    Collections.singletonList(topicName),
                    new DescribeTopicsOptions().timeoutMs(timeoutSec * 1000));
            TopicDescription description = describeResult.topicNameValues()
                    .get(topicName).get(timeoutSec, TimeUnit.SECONDS);
            
            List<TopicInfo.PartitionInfo> partitionInfos = description.partitions().stream()
                    .map(partition -> {
                        TopicPartition tp = new TopicPartition(topicName, partition.partition());
                        
                        long earliestOffset = 0L;
                        long latestOffset = 0L;
                        try {
                            Map<TopicPartition, Long> beginningOffsets = adminClient.listOffsets(
                                    Collections.singletonMap(tp, OffsetSpec.earliest()))
                                    .all().get(5, TimeUnit.SECONDS)
                                    .entrySet().stream()
                                    .collect(Collectors.toMap(Map.Entry::getKey,
                                            e -> e.getValue().offset()));
                            earliestOffset = beginningOffsets.getOrDefault(tp, 0L);
                            
                            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                                    adminClient.listOffsets(
                                            Collections.singletonMap(tp, OffsetSpec.latest()))
                                            .all().get(5, TimeUnit.SECONDS);
                            if (endOffsets.containsKey(tp)) {
                                latestOffset = endOffsets.get(tp).offset();
                            }
                        } catch (TimeoutException e) {
                            log.debug("分区 {}-{} offset 获取超时（可能离线）: {}", topicName, partition.partition(), e.getMessage());
                        } catch (Exception e) {
                            log.debug("分区 {}-{} offset 获取失败: {}", topicName, partition.partition(), e.getMessage());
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
            
            // 获取配置信息
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
            Map<String, String> configs = new HashMap<>();
            try {
                DescribeConfigsResult configResult = adminClient.describeConfigs(
                        Collections.singletonList(resource),
                        new DescribeConfigsOptions().timeoutMs(5000));
                Config config = configResult.all().get(5, TimeUnit.SECONDS).get(resource);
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
        } catch (TimeoutException e) {
            log.warn("获取 Topic {} 详情超时: {}", topicName, e.getMessage());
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

    /**
     * 沿 cause 链判断异常是否为 Topic/分区不存在
     */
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

    /**
     * 清理数据库中已删除 Topic 的残留记录（topic_record 与消费量统计配置）
     */
    private void cleanupDeletedTopic(String clusterName, String topicName) {
        try {
            topicRecordRepository.findByClusterNameAndTopicName(clusterName, topicName)
                    .ifPresent(topicRecordRepository::delete);
            statTopicRepository.findByClusterNameAndTopicName(clusterName, topicName)
                    .ifPresent(statTopicRepository::delete);
        } catch (Exception e) {
            log.debug("清理已删除 Topic {} 的数据库残留失败: {}", topicName, e.getMessage());
        }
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
        cleanupDeletedTopic(clusterName, topicName);
    }
    
    /**
     * 增加分区
     */
    public void increasePartitions(String clusterName, String topicName, int newPartitionCount) 
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);

        // 前置校验：Kafka 仅支持增加分区，减少分区会直接失败，这里给出明确提示
        TopicInfo current = getTopicDetail(clusterName, topicName);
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
        Map<String, Map<String, String>> result = new HashMap<>();
        if (topicNames == null || topicNames.isEmpty()) {
            return result;
        }
        Admin adminClient = adminService.getAdminClient(clusterName);
        List<ConfigResource> resources = topicNames.stream()
                .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name))
                .collect(Collectors.toList());
        try {
            Map<ConfigResource, Config> configs = adminClient
                    .describeConfigs(resources, new DescribeConfigsOptions().includeSynonyms(false).timeoutMs(15_000))
                    .all().get(20, TimeUnit.SECONDS);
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

    /**
     * 读取 Topic 配置明细（含来源 / 是否默认值 / 只读 / 敏感），供配置编辑弹窗使用。
     */
    public Map<String, Object> getTopicConfigEntries(String clusterName, String topicName) throws Exception {
        Admin adminClient = adminService.getAdminClient(clusterName);
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        Config config = adminClient.describeConfigs(Collections.singletonList(resource),
                        new DescribeConfigsOptions().includeSynonyms(false).timeoutMs(10_000))
                .all().get(15, TimeUnit.SECONDS).get(resource);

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
    public Map<String, Object> getTopicPartitionOffsets(String clusterName, String topicName, String groupId) throws Exception {
        Admin adminClient = adminService.getAdminClient(clusterName);
        List<PartitionSnapshot> snapshots = describePartitionSnapshots(adminClient, Collections.singletonList(topicName));
        if (snapshots.isEmpty()) {
            throw new IllegalArgumentException("Topic " + topicName + " 不存在或没有分区");
        }

        Map<TopicPartition, OffsetAndMetadata> committed = Collections.emptyMap();
        if (groupId != null && !groupId.isBlank()) {
            try {
                committed = adminClient.listConsumerGroupOffsets(groupId)
                        .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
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
            invalidateConsumerGroupCache(clusterName);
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
        invalidateConsumerGroupCache(clusterName);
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
                topics = listTopics(clusterName, false).stream().map(TopicInfo::getName).collect(Collectors.toList());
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
    @SuppressWarnings("deprecation")
    public List<ConsumerGroupInfo> listConsumerGroups(String clusterName)
            throws ExecutionException, InterruptedException {
        long now = System.currentTimeMillis();
        GroupListSnapshot snapshot = groupListSnapshots.get(clusterName);
        if (snapshot != null && snapshot.expireAt() > now) {
            if (snapshot.error() != null) {
                // 熔断窗口内直接失败，调用方立即降级为空列表（不再等待超时）
                throw new ExecutionException(snapshot.error(), null);
            }
            return new ArrayList<>(snapshot.groups());
        }

        Admin adminClient = adminService.getAdminClient(clusterName);

        // 使用 listConsumerGroups() API（虽然标记为deprecated，但是标准用法）
        Collection<ConsumerGroupListing> groups;
        try {
            groups = adminClient.listConsumerGroups(
                            new ListConsumerGroupsOptions().timeoutMs(GROUP_LIST_TIMEOUT_MS))
                    .all().get(GROUP_LIST_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (TimeoutException e) {
            throw markGroupListFailure(clusterName, "查询消费者组超时", e, now);
        } catch (ExecutionException e) {
            throw markGroupListFailure(clusterName, rootMessage(e), e, now);
        }

        List<ConsumerGroupInfo> list = groups.stream()
                .map(group -> ConsumerGroupInfo.builder()
                        .groupId(group.groupId())
                        .state(group.state() != null ? group.state().toString() : "UNKNOWN")
                        .build())
                .collect(Collectors.toList());
        groupListSnapshots.put(clusterName, new GroupListSnapshot(list, now + GROUP_LIST_CACHE_MS, null));
        return list;
    }

    /**
     * 记录一次消费者组查询失败并在熔断窗口内直接抛错（调用方立即降级），避免每次加载都等待超时。
     */
    private ExecutionException markGroupListFailure(String clusterName, String message,
                                                    Throwable cause, long now) {
        groupListSnapshots.put(clusterName,
                new GroupListSnapshot(Collections.emptyList(), now + GROUP_LIST_COOLDOWN_MS, message));
        log.warn("查询消费者组失败({}), 接下来 {}s 内跳过该集群的消费者组查询: {}",
                message, GROUP_LIST_COOLDOWN_MS / 1000, message);
        return new ExecutionException(message, cause);
    }

    /** 失效消费者组列表缓存（新建/删除消费者组、重置位点后调用） */
    public void invalidateConsumerGroupCache(String clusterName) {
        if (clusterName != null) {
            groupListSnapshots.remove(clusterName);
        }
    }

    /**
     * 获取消费者组列表并附带成员数。
     * <p>通过一次批量 {@code describeConsumerGroups} 填充成员数，
     * 替代前端逐组请求详情（N+1），显著加快「消费者」页加载。
     */
    public List<ConsumerGroupInfo> listConsumerGroupsWithMemberCount(String clusterName)
            throws ExecutionException, InterruptedException {
        List<ConsumerGroupInfo> groups;
        try {
            groups = listConsumerGroups(clusterName);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ArrayList<>();
        } catch (Exception e) {
            // 查询失败（超时 / Broker 不可达）时直接返回空列表：页面立即展示「暂无消费者组」，不再等 5s
            log.debug("查询消费者组失败，按空列表返回: {}", e.getMessage());
            return new ArrayList<>();
        }
        if (groups.isEmpty()) {
            return groups;
        }
        List<String> groupIds = groups.stream()
                .map(ConsumerGroupInfo::getGroupId)
                .collect(Collectors.toList());

        Map<String, Integer> memberCounts = new HashMap<>();
        try {
            Map<String, KafkaFuture<ConsumerGroupDescription>> futures =
                    adminService.getAdminClient(clusterName).describeConsumerGroups(groupIds).describedGroups();
            for (Map.Entry<String, KafkaFuture<ConsumerGroupDescription>> e : futures.entrySet()) {
                try {
                    ConsumerGroupDescription desc = e.getValue().get(5, TimeUnit.SECONDS);
                    memberCounts.put(e.getKey(), desc.members() != null ? desc.members().size() : 0);
                } catch (Exception ignored) {
                    // 单个组失败不影响其它组
                }
            }
        } catch (Exception e) {
            log.debug("批量查询消费者组成员数失败: {}", e.getMessage());
        }

        for (ConsumerGroupInfo g : groups) {
            g.setMemberCount(memberCounts.getOrDefault(g.getGroupId(), 0));
        }
        return groups;
    }
    
    /**
     * 获取消费者组详情
     */
    public ConsumerGroupInfo getConsumerGroupDetail(String clusterName, String groupId) 
            throws ExecutionException, InterruptedException {
        Admin adminClient = adminService.getAdminClient(clusterName);
        
        // 获取组成员
        DescribeConsumerGroupsResult describeResult = adminClient.describeConsumerGroups(Collections.singletonList(groupId));
        ConsumerGroupDescription groupDesc;
        try {
            groupDesc = describeResult.describedGroups().get(groupId).get(5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new ExecutionException("查询消费者组详情超时: " + groupId, e);
        }
        
        List<ConsumerGroupInfo.MemberInfo> members = groupDesc.members().stream()
                .map(member -> ConsumerGroupInfo.MemberInfo.builder()
                        .memberId(member.consumerId())
                        .clientId(member.clientId())
                        .host(member.host())
                        .assignments(member.assignment().topicPartitions().stream()
                                .map(tp -> tp.topic() + "-" + tp.partition())
                                .collect(Collectors.toList()))
                        .build())
                .collect(Collectors.toList());
        
        // 获取offset信息（显式超时，避免协调器不可达时长时间阻塞）
        Map<TopicPartition, OffsetAndMetadata> offsets;
        try {
            offsets = adminClient.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new ExecutionException("查询消费者组位点超时: " + groupId, e);
        }
        
        // 获取最新的log end offset
        Set<TopicPartition> topicPartitions = offsets.keySet();
        Map<TopicPartition, OffsetSpec> offsetSpecs = topicPartitions.stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets;
        try {
            endOffsets = adminClient.listOffsets(offsetSpecs).all().get(5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new ExecutionException("查询分区最新位点超时: " + groupId, e);
        }
        
        List<ConsumerGroupInfo.TopicOffsetInfo> offsetInfos = offsets.entrySet().stream()
                .map(entry -> {
                    TopicPartition tp = entry.getKey();
                    long currentOffset = entry.getValue().offset();
                    long logEndOffset = endOffsets.containsKey(tp) ? endOffsets.get(tp).offset() : 0;
                    
                    return ConsumerGroupInfo.TopicOffsetInfo.builder()
                            .topic(tp.topic())
                            .partition(tp.partition())
                            .currentOffset(currentOffset)
                            .logEndOffset(logEndOffset)
                            .lag(logEndOffset - currentOffset)
                            .build();
                })
                .collect(Collectors.toList());
        
        return ConsumerGroupInfo.builder()
                .groupId(groupId)
                .state(groupDesc.state().toString())
                .protocol(groupDesc.partitionAssignor() != null ? groupDesc.partitionAssignor() : "")
                .members(members)
                .offsets(offsetInfos)
                .build();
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
            for (ConsumerGroupInfo g : listConsumerGroupsWithOffsets(clusterName)) {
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
        List<ConsumerGroupInfo> result = new ArrayList<>();
        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            List<ConsumerGroupInfo> groups = listConsumerGroups(clusterName);
            if (groups.isEmpty()) {
                return result;
            }
            List<String> groupIds = groups.stream()
                    .map(ConsumerGroupInfo::getGroupId)
                    .collect(Collectors.toList());

            // 1. 批量查询组描述（状态 / 成员）—— 单次请求，逐 Future 取值
            Map<String, ConsumerGroupDescription> descriptions = new HashMap<>();
            try {
                Map<String, KafkaFuture<ConsumerGroupDescription>> futures =
                        adminClient.describeConsumerGroups(groupIds).describedGroups();
                for (Map.Entry<String, KafkaFuture<ConsumerGroupDescription>> e : futures.entrySet()) {
                    try {
                        descriptions.put(e.getKey(), e.getValue().get(5, TimeUnit.SECONDS));
                    } catch (Exception ignored) {
                    }
                }
            } catch (Exception e) {
                log.debug("批量查询消费者组描述失败: {}", e.getMessage());
            }

            // 2. 批量查询各组的提交位点（单次调用，Admin 按 coordinator 批量发送，替代逐组 N 次请求）
            Map<String, Map<TopicPartition, OffsetAndMetadata>> groupOffsets = new HashMap<>();
            try {
                Map<String, ListConsumerGroupOffsetsSpec> offsetSpecs = new LinkedHashMap<>();
                for (String groupId : groupIds) {
                    // 不指定 topicPartitions 表示查询该组全部已提交分区（与原逐组行为一致）
                    offsetSpecs.put(groupId, new ListConsumerGroupOffsetsSpec());
                }
                ListConsumerGroupOffsetsResult batchResult = adminClient.listConsumerGroupOffsets(offsetSpecs);
                for (String groupId : groupIds) {
                    try {
                        Map<TopicPartition, OffsetAndMetadata> offsets =
                                batchResult.partitionsToOffsetAndMetadata(groupId).get(5, TimeUnit.SECONDS);
                        if (offsets != null) {
                            groupOffsets.put(groupId, offsets);
                        }
                    } catch (Exception e) {
                        // 单个组失败不影响其他组
                        log.debug("查询消费者组 {} offset 失败: {}", groupId, e.getMessage());
                    }
                }
            } catch (Exception e) {
                log.debug("批量查询消费者组 offset 失败: {}", e.getMessage());
            }

            // 3. 批量查询所有涉及分区的最新位点
            Set<TopicPartition> allPartitions = new HashSet<>();
            for (Map<TopicPartition, OffsetAndMetadata> offsets : groupOffsets.values()) {
                if (offsets != null) {
                    allPartitions.addAll(offsets.keySet());
                }
            }
            Map<TopicPartition, Long> endOffsets = new HashMap<>();
            if (!allPartitions.isEmpty()) {
                Map<TopicPartition, OffsetSpec> offsetSpecs = new HashMap<>();
                for (TopicPartition tp : allPartitions) {
                    offsetSpecs.put(tp, OffsetSpec.latest());
                }
                try {
                    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> info =
                            adminClient.listOffsets(offsetSpecs).all().get(5, TimeUnit.SECONDS);
                    for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e : info.entrySet()) {
                        endOffsets.put(e.getKey(), e.getValue().offset());
                    }
                } catch (Exception e) {
                    log.debug("批量查询分区最新位点失败: {}", e.getMessage());
                }
            }

            // 4. 组装结果
            for (ConsumerGroupInfo g : groups) {
                String groupId = g.getGroupId();
                ConsumerGroupDescription desc = descriptions.get(groupId);

                List<ConsumerGroupInfo.MemberInfo> members = new ArrayList<>();
                if (desc != null) {
                    for (MemberDescription m : desc.members()) {
                        members.add(ConsumerGroupInfo.MemberInfo.builder()
                                .memberId(m.consumerId())
                                .clientId(m.clientId())
                                .host(m.host())
                                .build());
                    }
                }

                List<ConsumerGroupInfo.TopicOffsetInfo> offsetInfos = new ArrayList<>();
                Map<TopicPartition, OffsetAndMetadata> offsets = groupOffsets.get(groupId);
                if (offsets != null) {
                    for (Map.Entry<TopicPartition, OffsetAndMetadata> e : offsets.entrySet()) {
                        TopicPartition tp = e.getKey();
                        long current = e.getValue().offset();
                        long end = endOffsets.getOrDefault(tp, current);
                        offsetInfos.add(ConsumerGroupInfo.TopicOffsetInfo.builder()
                                .topic(tp.topic())
                                .partition(tp.partition())
                                .currentOffset(current)
                                .logEndOffset(end)
                                .lag(Math.max(0, end - current))
                                .build());
                    }
                }

                result.add(ConsumerGroupInfo.builder()
                        .groupId(groupId)
                        .state(desc != null ? desc.state().toString() : g.getState())
                        .protocol(desc != null && desc.partitionAssignor() != null ? desc.partitionAssignor() : "")
                        .members(members)
                        .offsets(offsetInfos)
                        .build());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.debug("批量获取消费者组 Lag 明细被中断");
        } catch (Exception e) {
            // 失败已由 listConsumerGroups 记录一次 WARN 并熔断 60s，这里只降级返回空，避免刷新即刷屏
            log.debug("批量获取消费者组 Lag 明细失败: {}", e.getMessage());
        }
        return result;
    }

    // ==================== 性能监控 ====================

    /**
     * 获取集群性能指标（实时）
     * 使用 Admin 内置 metrics 获取连接和请求性能数据
     */
    public Map<String, Object> getPerformanceMetrics(String clusterName) {
        Map<String, Object> result = new HashMap<>();
        Admin adminClient = adminService.getAdminClient(clusterName);

        try {
            // 1. 获取 Admin 内置指标
            Map<org.apache.kafka.common.MetricName, ? extends org.apache.kafka.common.Metric> metrics
                    = adminClient.metrics();
            Map<String, Double> perfData = new HashMap<>();

            for (Map.Entry<org.apache.kafka.common.MetricName, ? extends org.apache.kafka.common.Metric> entry : metrics.entrySet()) {
                String name = entry.getKey().name();
                Object value = entry.getValue().metricValue();
                if (value instanceof Number) {
                    double d = ((Number) value).doubleValue();
                    if (!Double.isNaN(d) && !Double.isInfinite(d)) {
                        perfData.put(name, d);
                    }
                }
            }

            // 2. 构建响应数据
            Map<String, Object> perfResult = new HashMap<>();

            // 吞吐量（累计/速率）
            perfResult.put("bytesInTotal", perfData.getOrDefault("incoming-byte-total", 0.0));
            perfResult.put("bytesOutTotal", perfData.getOrDefault("outgoing-byte-total", 0.0));
            perfResult.put("bytesInRate", perfData.getOrDefault("incoming-byte-rate", 0.0));
            perfResult.put("bytesOutRate", perfData.getOrDefault("outgoing-byte-rate", 0.0));

            // 请求速率
            perfResult.put("requestRate", perfData.getOrDefault("request-rate", 0.0));
            perfResult.put("requestTotal", perfData.getOrDefault("request-total", 0.0));
            perfResult.put("responseRate", perfData.getOrDefault("response-rate", 0.0));

            // 请求延迟（ms）
            perfResult.put("requestLatencyAvg", perfData.getOrDefault("request-latency-avg", 0.0));
            perfResult.put("requestLatencyMax", perfData.getOrDefault("request-latency-max", 0.0));

            // 连接指标
            perfResult.put("connectionCount", perfData.getOrDefault("connection-count", 0.0));
            perfResult.put("connectionCreationRate", perfData.getOrDefault("connection-creation-rate", 0.0));
            perfResult.put("ioRatio", perfData.getOrDefault("io-ratio", 0.0));
            perfResult.put("ioWaitRatio", perfData.getOrDefault("io-wait-ratio", 0.0));

            // 消息读写速率（条/分钟）：基于 log end offset / committed offset 差值统计，取最近一次集群汇总值
            perfResult.put("produceRateTotal", latestClusterMetric(clusterName, "produce_rate_total"));
            perfResult.put("consumeRateTotal", latestClusterMetric(clusterName, "consume_rate_total"));

            // 3. 获取集群节点数作为补充
            try {
                var cluster = adminClient.describeCluster();
                var nodes = cluster.nodes().get(5, TimeUnit.SECONDS);
                perfResult.put("brokerCount", (double) nodes.size());
            } catch (Exception e) {
                perfResult.put("brokerCount", 0.0);
            }

            // 4. 计算消息吞吐量（通过 Offset 差值估算，每分钟采样一次）
            try {
                LocalDateTime end = LocalDateTime.now();
                LocalDateTime start = end.minusMinutes(1);
                List<MetricsSnapshot> offsets = metricsSnapshotRepository
                        .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
                                clusterName, "end_offset", start, end);
                if (!offsets.isEmpty()) {
                    var first = offsets.get(0).getMetricValue();
                    var last = offsets.get(offsets.size() - 1).getMetricValue();
                    perfResult.put("estimatedMsgRate", last - first);
                } else {
                    perfResult.put("estimatedMsgRate", 0.0);
                }
            } catch (Exception e) {
                perfResult.put("estimatedMsgRate", 0.0);
            }

            result.put("success", true);
            result.put("data", perfResult);
        } catch (Exception e) {
            log.warn("获取性能指标失败: {}", e.getMessage());
            result.put("success", false);
            result.put("error", e.getMessage());
        }
        return result;
    }

    // ==================== 消息速率统计（offset 差值法） ====================

    /**
     * 获取每个 Topic 的 log end offset 总和（用于计算生产消息速率）
     * @return Map<topicName, 所有分区 end offset 之和>
     */
    public Map<String, Long> getTopicEndOffsets(String clusterName) {
        Map<String, Long> result = new HashMap<>();
        Admin adminClient = adminService.getAdminClient(clusterName);
        try {
            List<TopicInfo> topics = listTopics(clusterName, false);
            // 汇总所有 Topic 的分区后一次 listOffsets：
            // 原实现按 Topic 逐个调用（Topic 上百时单轮采集即超过 1 分钟周期，采集持续滞后）
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            for (TopicInfo topic : topics) {
                if (topic.getPartitions() == null) continue;
                for (TopicInfo.PartitionInfo p : topic.getPartitions()) {
                    specs.put(new TopicPartition(topic.getName(), p.getPartition()), OffsetSpec.latest());
                }
            }
            if (specs.isEmpty()) return result;

            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets =
                    adminClient.listOffsets(specs).all().get(30, TimeUnit.SECONDS);
            for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e : offsets.entrySet()) {
                result.merge(e.getKey().topic(), e.getValue().offset(), Long::sum);
            }
        } catch (Exception e) {
            log.debug("获取 Topic end offsets 失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 批量获取指定 Topic 各分区 log end offset 之和（1 次 describeTopics + 1 次 listOffsets）。
     * <p>相比 {@link #getTopicEndOffsets(String)} 会遍历全部 Topic，本方法只针对传入的 Topic 拉取，
     * 适合"只统计白名单 Topic"的场景。
     *
     * @return Map&lt;topicName, 所有分区 end offset 之和&gt;
     */
    public Map<String, Long> getTopicEndOffsetsForTopics(String clusterName, Collection<String> topicNames) {
        Map<String, Long> result = new HashMap<>();
        if (topicNames == null || topicNames.isEmpty()) {
            return result;
        }
        Admin adminClient = adminService.getAdminClient(clusterName);
        try {
            Map<String, KafkaFuture<TopicDescription>> futures =
                    adminClient.describeTopics(topicNames).topicNameValues();
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            for (Map.Entry<String, KafkaFuture<TopicDescription>> e : futures.entrySet()) {
                try {
                    TopicDescription td = e.getValue().get(10, TimeUnit.SECONDS);
                    for (TopicPartitionInfo p : td.partitions()) {
                        specs.put(new TopicPartition(e.getKey(), p.partition()), OffsetSpec.latest());
                    }
                } catch (Exception ignored) {
                    // 该 Topic 不存在或查询失败：跳过，不影响其他 Topic
                }
            }
            if (specs.isEmpty()) {
                return result;
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> info =
                    adminClient.listOffsets(specs).all().get(10, TimeUnit.SECONDS);
            for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e : info.entrySet()) {
                result.merge(e.getKey().topic(), e.getValue().offset(), Long::sum);
            }
        } catch (Exception e) {
            log.debug("批量获取指定 Topic end offsets 失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 获取每个消费者组的 committed offset 总和（用于计算消费消息速率）
     * @return Map<groupId, 所有分区 committed offset 之和>
     */
    public Map<String, Long> getGroupCommittedOffsets(String clusterName) {
        Map<String, Long> result = new HashMap<>();
        Admin adminClient = adminService.getAdminClient(clusterName);
        try {
            List<ConsumerGroupInfo> groups = listConsumerGroups(clusterName);
            if (groups.isEmpty()) {
                return result;
            }
            // 批量查询提交位点（单次调用，按 coordinator 批量发送，替代逐组 N 次请求）
            Map<String, ListConsumerGroupOffsetsSpec> offsetSpecs = new LinkedHashMap<>();
            for (ConsumerGroupInfo g : groups) {
                offsetSpecs.put(g.getGroupId(), new ListConsumerGroupOffsetsSpec());
            }
            ListConsumerGroupOffsetsResult batchResult = adminClient.listConsumerGroupOffsets(offsetSpecs);
            for (ConsumerGroupInfo g : groups) {
                String groupId = g.getGroupId();
                try {
                    Map<TopicPartition, OffsetAndMetadata> offsets =
                            batchResult.partitionsToOffsetAndMetadata(groupId).get(10, TimeUnit.SECONDS);
                    if (offsets == null) continue;
                    long total = offsets.values().stream()
                            .mapToLong(OffsetAndMetadata::offset).sum();
                    result.put(groupId, total);
                } catch (Exception e) {
                    log.debug("获取消费者组 {} committed offset 失败: {}", groupId, e.getMessage());
                }
            }
        } catch (Exception e) {
            log.debug("获取消费者组 offsets 失败: {}", e.getMessage());
        }
        return result;
    }

    // ==================== Topic 生产者监控 ====================

    /**
     * Topic 生产者监控概览：各 Topic 的消息总量与生产速率（条/分钟）
     * <p>
     * 速率来源于 metrics_snapshot 的 topic_msg_rate（每 60 秒采集一次，基于 log end offset 差值），
     * 因此对任意生产者（无论是否开启幂等）都有效。
     */
    public Map<String, Object> getProducerOverview(String clusterName, int minutes) {
        int window = Math.max(5, Math.min(minutes, 1440));
        LocalDateTime end = LocalDateTime.now();
        LocalDateTime start = end.minusMinutes(window);

        // 1. 各 Topic 的生产速率采样
        Map<String, List<MetricsSnapshot>> rateByTopic = new LinkedHashMap<>();
        List<MetricsSnapshot> snapshots = metricsSnapshotRepository
                .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
                        clusterName, "topic_msg_rate", start, end);
        for (MetricsSnapshot s : snapshots) {
            rateByTopic.computeIfAbsent(s.getMetricKey(), k -> new ArrayList<>()).add(s);
        }

        // 2. 汇总每个 Topic 的总消息量与速率指标
        List<Map<String, Object>> topics = new ArrayList<>();
        long totalMessages = 0;
        int activeCount = 0;
        double totalRate = 0;

        try {
            for (TopicInfo t : listTopics(clusterName, false)) {
                List<MetricsSnapshot> rates = rateByTopic.getOrDefault("topic-" + t.getName(),
                        Collections.emptyList());

                double latestRate = 0;
                double sumRate = 0;
                String lastActiveAt = null;
                for (MetricsSnapshot m : rates) {
                    double v = m.getMetricValue() == null ? 0 : m.getMetricValue();
                    latestRate = v;   // 已按时间升序，最后一次即最新速率
                    sumRate += v;
                    if (v > 0) {
                        lastActiveAt = formatMetricTime(m.getRecordedAt());
                    }
                }

                long topicMessages = 0;
                int partitionCount = 0;
                if (t.getPartitions() != null) {
                    partitionCount = t.getPartitions().size();
                    for (TopicInfo.PartitionInfo p : t.getPartitions()) {
                        topicMessages += p.getLatestOffset();
                    }
                }

                Map<String, Object> row = new LinkedHashMap<>();
                row.put("name", t.getName());
                row.put("internal", t.isInternal());
                row.put("partitionCount", partitionCount);
                row.put("totalMessages", topicMessages);
                row.put("latestRate", round2(latestRate));
                row.put("avgRate", rates.isEmpty() ? 0.0 : round2(sumRate / rates.size()));
                row.put("recentAdded", Math.round(sumRate));  // 窗口内累计新增（各分钟速率之和，近似值）
                row.put("lastActiveAt", lastActiveAt);
                row.put("active", latestRate > 0);
                topics.add(row);

                totalMessages += topicMessages;
                totalRate += latestRate;
                if (latestRate > 0) {
                    activeCount++;
                }
            }
        } catch (Exception e) {
            log.debug("生产者监控获取 Topic 失败: {}", e.getMessage());
        }

        // 按最新速率倒序（活跃的排在前面）
        topics.sort((a, b) -> Double.compare((Double) b.get("latestRate"), (Double) a.get("latestRate")));

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("topicCount", topics.size());
        stats.put("activeTopicCount", activeCount);
        stats.put("totalRate", round2(totalRate));
        stats.put("totalMessages", totalMessages);
        stats.put("windowMinutes", window);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("topics", topics);
        result.put("stats", stats);
        return result;
    }

    /**
     * 获取指定 Topic 的活跃生产者状态（Admin.describeProducers）
     * <p>
     * 注意：生产者 ID 由 broker 为「幂等 / 事务」生产者分配，未开启幂等的生产者不会上报，
     * 因此结果可能为空。
     */
    public Map<String, Object> getTopicProducers(String clusterName, String topic) {
        List<Map<String, Object>> producers = new ArrayList<>();
        int partitionCount = 0;
        String message = null;

        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            TopicInfo detail = getTopicDetail(clusterName, topic);

            List<TopicPartition> partitions = new ArrayList<>();
            if (detail != null && detail.getPartitions() != null) {
                partitionCount = detail.getPartitions().size();
                for (TopicInfo.PartitionInfo p : detail.getPartitions()) {
                    partitions.add(new TopicPartition(topic, p.getPartition()));
                }
            }

            if (!partitions.isEmpty()) {
                // 单次请求按分区分发，逐分区取结果以容忍个别分区失败
                DescribeProducersResult describe = adminClient.describeProducers(partitions);
                for (TopicPartition tp : partitions) {
                    try {
                        DescribeProducersResult.PartitionProducerState state =
                                describe.partitionResult(tp).get(10, TimeUnit.SECONDS);
                        if (state == null || state.activeProducers() == null) {
                            continue;
                        }
                        // 一个分区可能存在多个活跃生产者（如发生过 leader 切换）
                        for (ProducerState st : state.activeProducers()) {
                            Map<String, Object> row = new LinkedHashMap<>();
                            row.put("partition", tp.partition());
                            row.put("producerId", st.producerId());
                            row.put("producerEpoch", st.producerEpoch());
                            row.put("lastSequence", st.lastSequence());
                            row.put("lastTimestamp", st.lastTimestamp());
                            row.put("coordinatorEpoch", st.coordinatorEpoch().isPresent()
                                    ? (Object) st.coordinatorEpoch().getAsInt() : null);
                            row.put("currentTxnStartOffset", st.currentTransactionStartOffset().isPresent()
                                    ? (Object) st.currentTransactionStartOffset().getAsLong() : null);
                            producers.add(row);
                        }
                    } catch (Exception ignored) {
                        // 该分区暂无生产者状态或查询失败，跳过
                    }
                }
            }

            producers.sort(Comparator.comparingLong(m -> ((Number) m.get("partition")).longValue()));
            if (producers.isEmpty()) {
                message = "未检测到活跃生产者。仅「幂等 / 事务」生产者会持有 producerId（Kafka 3.0+ 客户端默认开启幂等），"
                        + "普通非幂等生产者不会上报，此时可参考上方「生产速率」判断是否有写入。";
            }
        } catch (Exception e) {
            log.debug("获取 Topic {} 活跃生产者失败: {}", topic, e.getMessage());
            message = "查询活跃生产者失败: " + e.getMessage();
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("topic", topic);
        result.put("partitionCount", partitionCount);
        result.put("producers", producers);
        result.put("message", message);
        return result;
    }

    private double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    /** 读取指定指标类型最近一次的集群级（metricKey=cluster）汇总值 */
    private double latestClusterMetric(String clusterName, String metricType) {
        try {
            MetricsSnapshot snapshot = metricsSnapshotRepository
                    .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(
                            clusterName, metricType, "cluster");
            return snapshot != null && snapshot.getMetricValue() != null ? snapshot.getMetricValue() : 0.0;
        } catch (Exception e) {
            log.debug("读取指标 {} 失败: {}", metricType, e.getMessage());
            return 0.0;
        }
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
            List<TopicInfo> topicList = listTopics(clusterName, false);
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
            List<ConsumerGroupInfo> groupList = listConsumerGroupsWithOffsets(clusterName);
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
        Map<String, Object> result = new HashMap<>();

        // 1. Topic 列表（含分区明细）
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

        // 2. 消费者订阅聚合（订阅组数 / 总积压 / 订阅明细）
        int groupCount = 0;
        int linkCount = 0;
        long globalLag = 0;
        try {
            List<ConsumerGroupInfo> groupList = listConsumerGroupsWithOffsets(clusterName);
            groupCount = groupList.size();
            for (ConsumerGroupInfo g : groupList) {
                if (g.getOffsets() == null || g.getOffsets().isEmpty()) continue;
                Map<String, List<ConsumerGroupInfo.TopicOffsetInfo>> byTopic = new LinkedHashMap<>();
                for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
                    byTopic.computeIfAbsent(o.getTopic(), k -> new ArrayList<>()).add(o);
                }
                for (Map.Entry<String, List<ConsumerGroupInfo.TopicOffsetInfo>> entry : byTopic.entrySet()) {
                    Map<String, Object> owner = byName.get(entry.getKey());
                    if (owner == null) continue; // 订阅了当前列表中不存在的 Topic，跳过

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
