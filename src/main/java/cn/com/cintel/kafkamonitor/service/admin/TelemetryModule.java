package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.common.ClusterScopedCache;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import cn.com.cintel.kafkamonitor.metrics.MetricsSnapshotStore;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import cn.com.cintel.kafkamonitor.service.telemetry.HealthSample;
import cn.com.cintel.kafkamonitor.service.telemetry.PerformanceSample;
import cn.com.cintel.kafkamonitor.service.telemetry.TelemetrySamplePort;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.*;

/**
 * 遥测读取模块：集群健康 / 分区问题 / 磁盘 / 时序 / 性能指标 / 生产者监控。
 * <p>
 * 所有 Admin Future 的等待统一经 {@link AdminCall} seam（仅机械部分：超时、中断恢复、
 * 异常包装、debug 日志）；降级策略（{@code success:false} / 空列表 / null / message）
 * 留在本模块的各调用点。健康 / 分区问题 / 磁盘三个纯 TTL 缓存统一交给
 * {@link ClusterScopedCache}（含改名时旧名与新名一并清理）；时序缓存因复合 key +
 * 容量淘汰仍由本模块自管，并通过 {@link ClusterConfigChangedEvent} 失效。
 */
@Service
public class TelemetryModule implements TelemetrySamplePort {

    private static final Logger log = LoggerFactory.getLogger(TelemetryModule.class);

    /** 时序图时间刻度格式 HH:mm:ss */
    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss");
    /** 时序图单个指标最多返回的序列数（按峰值取 Top N） */
    private static final int MAX_TIME_SERIES = 12;
    /** 时序图最多返回的时间点数（超出则按桶降采样） */
    private static final int MAX_TIME_POINTS = 360;
    /** 时序数据缓存有效期（毫秒） */
    private static final long TIME_SERIES_CACHE_MS = 30_000L;
    /** 时序缓存最大条目数，超出后先清理过期项 */
    private static final int MAX_TIME_SERIES_CACHE_ENTRIES = 200;
    /** 健康 / 分区问题缓存有效期（毫秒）：describeTopics 开销大 */
    private static final long CLUSTER_HEALTH_CACHE_MS = 30_000L;
    /** 磁盘使用率缓存有效期（毫秒）：describeLogDirs 较重 */
    private static final long DISK_USAGE_CACHE_MS = 300_000L;
    /** 交给 ClusterScopedCache 的命名缓存实例名 */
    private static final String CACHE_HEALTH = "telemetry-health";
    private static final String CACHE_PARTITION_ISSUES = "telemetry-partition-issues";
    private static final String CACHE_DISK_USAGE = "telemetry-disk-usage";

    /** 健康 / 分区问题 / 磁盘读取的单次等待超时（毫秒） */
    private static final long READ_TIMEOUT_MS = 10_000L;
    /** 节点数探测等待超时（毫秒） */
    private static final long NODE_TIMEOUT_MS = 5_000L;

    private final Map<String, CachedTimeSeries> timeSeriesCache = new ConcurrentHashMap<>();

    private static class CachedTimeSeries {
        final Map<String, Object> data;
        final long expireAt;
        CachedTimeSeries(Map<String, Object> data, long expireAt) {
            this.data = data;
            this.expireAt = expireAt;
        }
    }

    /** 健康 / 分区问题共用的分区视图：listTopics + describeTopics 的结果 */
    private record PartitionView(String topic, TopicPartitionInfo info) {}

    private final KafkaAdminService adminService;
    private final AdminCall adminCall;
    private final MetricsSnapshotStore metricsSnapshotStore;
    private final TopicModule topicModule;
    private final ClusterScopedCache cache;
    private final Clock clock;

    @Autowired
    public TelemetryModule(KafkaAdminService adminService, AdminCall adminCall,
                           MetricsSnapshotStore metricsSnapshotStore, TopicModule topicModule,
                           ClusterScopedCache cache) {
        this(adminService, adminCall, metricsSnapshotStore, topicModule, cache, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock 使时序 / 性能 / 生产者窗口可断言。 */
    public TelemetryModule(KafkaAdminService adminService, AdminCall adminCall,
                           MetricsSnapshotStore metricsSnapshotStore, TopicModule topicModule,
                           ClusterScopedCache cache, Clock clock) {
        this.adminService = adminService;
        this.adminCall = adminCall;
        this.metricsSnapshotStore = metricsSnapshotStore;
        this.topicModule = topicModule;
        this.cache = cache;
        this.clock = clock;
    }

    // ==================== 缓存失效 ====================

    /** 集群连接配置变更后清时序缓存；改名时旧名与新名一并清理（其余缓存由 ClusterScopedCache 统一清）。 */
    @EventListener
    public void onClusterConfigChanged(ClusterConfigChangedEvent event) {
        event.forEachAffectedName(this::invalidateCache);
    }

    /** 失效指定集群的时序缓存；其余三个纯 TTL 缓存由 {@link ClusterScopedCache} 统一清理。 */
    public void invalidateCache(String clusterName) {
        if (clusterName == null) {
            return;
        }
        String prefix = clusterName + "|";
        timeSeriesCache.keySet().removeIf(key -> key.startsWith(prefix));
    }

    // ==================== 集群健康 / 分区问题 ====================

    /** 获取集群分区级健康指标（含副本/ISR/离线分区/控制器/Leader分布），带 30s TTL 缓存。 */
    public Map<String, Object> getClusterHealth(String clusterName) {
        Map<String, Object> cached = cache.get(CACHE_HEALTH, clusterName, CLUSTER_HEALTH_CACHE_MS);
        if (cached != null) {
            return cached;
        }
        Map<String, Object> data = computeClusterHealth(clusterName);
        // 仅缓存成功结果：失败时下次调用立即重试，避免把异常状态缓存住
        if (Boolean.TRUE.equals(data.get("success"))) {
            cache.put(CACHE_HEALTH, clusterName, data, CLUSTER_HEALTH_CACHE_MS);
        }
        return data;
    }

    /** 实际计算集群健康（无缓存）；失败返回 success:false（降级留在此调用点）。 */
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
            Node controller = adminCall.await(
                    clusterResult.controller(), READ_TIMEOUT_MS, "查询 Controller", clusterName);
            data.put("controllerId", controller != null ? controller.id() : -1);
            data.put("controllerHost", controller != null ? (controller.host() + ":" + controller.port()) : "unknown");
            try {
                String cid = adminCall.await(
                        clusterResult.clusterId(), READ_TIMEOUT_MS, "查询集群 ID", clusterName);
                data.put("clusterId", cid);
            } catch (Exception ignore) {
                data.put("clusterId", null);
            }

            int totalPartitions = 0;
            int totalReplicas = 0;
            int inSyncReplicas = 0;
            int underReplicatedPartitions = 0;
            int offlinePartitions = 0;
            Map<Integer, Integer> leaderDistribution = new LinkedHashMap<>();

            for (PartitionView view : describePartitionsSnapshot(clusterName)) {
                TopicPartitionInfo p = view.info();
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

            data.put("totalPartitions", totalPartitions);
            data.put("totalReplicas", totalReplicas);
            data.put("inSyncReplicas", inSyncReplicas);
            data.put("underReplicatedPartitions", underReplicatedPartitions);
            data.put("offlinePartitions", offlinePartitions);
            data.put("leaderDistribution", leaderDistribution);
            data.put("success", true);
            return data;
        } catch (Exception e) {
            log.debug("获取集群健康指标失败: {}", e.getMessage());
            data.put("success", false);
            data.put("error", e.getMessage());
            return data;
        }
    }

    /**
     * 健康 / 分区问题共用的 listTopics + describeTopics 快照。
     * 单个 Topic 描述失败跳过（与重构前语义一致），机械等待统一走 AdminCall。
     */
    private List<PartitionView> describePartitionsSnapshot(String clusterName) {
        Admin adminClient = adminService.getAdminClient(clusterName);
        Collection<String> topicNames = adminCall.await(
                adminClient.listTopics().names(), READ_TIMEOUT_MS, "查询 Topic 列表", clusterName);
        @SuppressWarnings("deprecation")
        Map<String, KafkaFuture<TopicDescription>> futures =
                adminClient.describeTopics(topicNames).topicNameValues();
        List<PartitionView> views = new ArrayList<>();
        for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : futures.entrySet()) {
            TopicDescription td;
            try {
                td = adminCall.await(entry.getValue(), READ_TIMEOUT_MS, "查询 Topic 描述", clusterName);
            } catch (AdminCallException ex) {
                continue; // 单个 Topic 失败不影响其它 Topic
            }
            for (TopicPartitionInfo p : td.partitions()) {
                views.add(new PartitionView(td.name(), p));
            }
        }
        return views;
    }

    /** 获取存在副本不足 / 离线分区的 Topic 明细，带 30s TTL 缓存。 */
    public List<Map<String, Object>> getPartitionIssues(String clusterName) {
        List<Map<String, Object>> cached = cache.get(CACHE_PARTITION_ISSUES, clusterName, CLUSTER_HEALTH_CACHE_MS);
        if (cached != null) {
            return cached;
        }
        List<Map<String, Object>> result = computePartitionIssues(clusterName);
        // 无条件缓存（失败空列表也缓存），与迁移前语义一致
        cache.put(CACHE_PARTITION_ISSUES, clusterName, result, CLUSTER_HEALTH_CACHE_MS);
        return result;
    }

    /** 实际计算分区问题明细（无缓存）；失败返回空列表（降级留在此调用点）。 */
    private List<Map<String, Object>> computePartitionIssues(String clusterName) {
        List<Map<String, Object>> result = new ArrayList<>();
        try {
            for (PartitionView view : describePartitionsSnapshot(clusterName)) {
                TopicPartitionInfo p = view.info();
                int repSize = p.replicas() != null ? p.replicas().size() : 0;
                int isrSize = p.isr() != null ? p.isr().size() : 0;
                boolean offline = p.leader() == null || p.leader().id() == -1;
                boolean underReplicated = repSize > isrSize;
                if (underReplicated || offline) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("topic", view.topic());
                    m.put("partition", p.partition());
                    m.put("leader", (p.leader() != null && p.leader().id() != -1) ? p.leader().id() : -1);
                    m.put("replicas", p.replicas() != null
                            ? p.replicas().stream().map(Node::id).collect(Collectors.toList())
                            : Collections.emptyList());
                    m.put("isr", p.isr() != null
                            ? p.isr().stream().map(Node::id).collect(Collectors.toList())
                            : Collections.emptyList());
                    m.put("underReplicated", underReplicated);
                    m.put("offline", offline);
                    result.add(m);
                }
            }
        } catch (Exception e) {
            log.debug("获取分区问题明细失败: {}", e.getMessage());
        }
        return result;
    }

    // ==================== 磁盘 ====================

    /** 获取日志目录所在磁盘的最高使用率（0~100，1 位小数）；失败返回 null。 */
    public Double getDiskUsagePercent(String clusterName) {
        Double cached = cache.get(CACHE_DISK_USAGE, clusterName, DISK_USAGE_CACHE_MS);
        if (cached != null) {
            return cached;
        }
        Double pct = computeDiskUsagePercent(clusterName);
        if (pct != null) {
            cache.put(CACHE_DISK_USAGE, clusterName, pct, DISK_USAGE_CACHE_MS);
        }
        return pct;
    }

    /** 实际计算磁盘使用率（无缓存）；失败返回 null。 */
    private Double computeDiskUsagePercent(String clusterName) {
        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            Collection<Node> nodes = adminCall.await(
                    adminClient.describeCluster().nodes(), READ_TIMEOUT_MS, "查询 Broker 节点", clusterName);
            if (nodes == null || nodes.isEmpty()) return null;
            List<Integer> brokerIds = nodes.stream().map(Node::id).collect(Collectors.toList());
            Map<Integer, Map<String, LogDirDescription>> all = adminCall.await(
                    adminClient.describeLogDirs(brokerIds).allDescriptions(),
                    READ_TIMEOUT_MS, "查询日志目录", clusterName);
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

    // ==================== 时序 ====================

    /** 获取时间序列指标数据（折线图用） */
    public Map<String, Object> getTimeSeriesMetrics(String clusterName, String type, int hours) {
        String cacheKey = clusterName + "|" + type + "|" + Math.min(hours, 24);
        long nowMs = System.currentTimeMillis();
        CachedTimeSeries cached = timeSeriesCache.get(cacheKey);
        if (cached != null && cached.expireAt > nowMs) {
            return cached.data;
        }

        Map<String, Object> result = new HashMap<>();
        LocalDateTime end = LocalDateTime.now(clock);
        LocalDateTime start = end.minusHours(Math.min(hours, 24));

        List<MetricsSnapshot> snapshots = metricsSnapshotStore.range(clusterName, type, null, start, end);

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
        result.put("metrics", new ArrayList<>(groupedByKey.keySet()));
        result.put("datasets", datasets);

        putTimeSeriesCache(cacheKey, new CachedTimeSeries(result, nowMs + TIME_SERIES_CACHE_MS));
        return result;
    }

    /** 获取多个指标类型的时序数据，并构建统一时间轴 */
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

    /** 写入时序缓存：超限时先清理过期项，极端情况才整体清空。 */
    private void putTimeSeriesCache(String cacheKey, CachedTimeSeries entry) {
        if (timeSeriesCache.size() > MAX_TIME_SERIES_CACHE_ENTRIES) {
            long now = System.currentTimeMillis();
            timeSeriesCache.entrySet().removeIf(e -> e.getValue().expireAt <= now);
        }
        if (timeSeriesCache.size() > MAX_TIME_SERIES_CACHE_ENTRIES) {
            timeSeriesCache.clear();
        }
        timeSeriesCache.put(cacheKey, entry);
    }

    private Map<String, Object> buildMultiTimeSeries(String clusterName, List<String> types, int hours) {
        LocalDateTime end = LocalDateTime.now(clock);
        LocalDateTime start = end.minusHours(Math.min(hours, 24));

        Map<String, List<MetricsSnapshot>> byType = new LinkedHashMap<>();
        Set<LocalDateTime> timeSet = new TreeSet<>();
        for (String type : types) {
            List<MetricsSnapshot> snapshots = metricsSnapshotStore.range(clusterName, type, null, start, end);
            byType.put(type, snapshots);
            for (MetricsSnapshot s : snapshots) {
                if (s.getRecordedAt() != null) {
                    timeSet.add(s.getRecordedAt());
                }
            }
        }

        List<LocalDateTime> slots = new ArrayList<>(timeSet);
        Map<LocalDateTime, Integer> slotIndex = new HashMap<>();
        List<String> axis = new ArrayList<>(slots.size());
        for (int i = 0; i < slots.size(); i++) {
            slotIndex.put(slots.get(i), i);
            axis.add(formatMetricTime(slots.get(i)));
        }

        int step = slots.size() > MAX_TIME_POINTS
                ? (int) Math.ceil(slots.size() / (double) MAX_TIME_POINTS) : 1;
        List<String> finalAxis = step <= 1 ? axis : downsampleAxis(axis, step);

        Map<String, Object> series = new LinkedHashMap<>();
        Map<String, Object> truncated = new LinkedHashMap<>();
        for (String type : types) {
            Map<String, Double[]> aligned = new LinkedHashMap<>();
            for (MetricsSnapshot s : byType.getOrDefault(type, Collections.emptyList())) {
                Integer idx = slotIndex.get(s.getRecordedAt());
                if (idx == null) {
                    continue;
                }
                Double[] arr = aligned.computeIfAbsent(s.getMetricKey(), k -> new Double[slots.size()]);
                arr[idx] = toDouble(s.getMetricValue());
            }

            List<String> keys = new ArrayList<>(aligned.keySet());
            if (keys.size() > MAX_TIME_SERIES) {
                keys.sort((a, b) -> Double.compare(peakOf(aligned.get(b)), peakOf(aligned.get(a))));
                keys = new ArrayList<>(keys.subList(0, MAX_TIME_SERIES));
                truncated.put(type, true);
            } else {
                truncated.put(type, false);
            }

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

    private List<String> downsampleAxis(List<String> axis, int step) {
        List<String> out = new ArrayList<>();
        for (int i = 0; i < axis.size(); i += step) {
            out.add(axis.get(Math.min(i + step, axis.size()) - 1));
        }
        return out;
    }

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

    private String formatMetricTime(LocalDateTime time) {
        return time == null ? "" : time.format(TIME_FORMATTER);
    }

    private double toDouble(Object value) {
        if (!(value instanceof Number)) {
            return 0.0;
        }
        double d = ((Number) value).doubleValue();
        return Math.round(d * 100.0) / 100.0;
    }

    private double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    // ==================== 性能 / 生产者监控 ====================

    /** 获取集群性能指标（实时）；失败返回 success:false。 */
    public Map<String, Object> getPerformanceMetrics(String clusterName) {
        Map<String, Object> result = new HashMap<>();
        Admin adminClient = adminService.getAdminClient(clusterName);

        try {
            Map<org.apache.kafka.common.MetricName, ? extends org.apache.kafka.common.Metric> metrics
                    = adminClient.metrics();
            Map<String, Double> perfData = new HashMap<>();
            for (Map.Entry<org.apache.kafka.common.MetricName, ? extends org.apache.kafka.common.Metric> entry
                    : metrics.entrySet()) {
                Object value = entry.getValue().metricValue();
                if (value instanceof Number) {
                    double d = ((Number) value).doubleValue();
                    if (!Double.isNaN(d) && !Double.isInfinite(d)) {
                        perfData.put(entry.getKey().name(), d);
                    }
                }
            }

            Map<String, Object> perfResult = new HashMap<>();
            perfResult.put("bytesInTotal", perfData.getOrDefault("incoming-byte-total", 0.0));
            perfResult.put("bytesOutTotal", perfData.getOrDefault("outgoing-byte-total", 0.0));
            perfResult.put("bytesInRate", perfData.getOrDefault("incoming-byte-rate", 0.0));
            perfResult.put("bytesOutRate", perfData.getOrDefault("outgoing-byte-rate", 0.0));
            perfResult.put("requestRate", perfData.getOrDefault("request-rate", 0.0));
            perfResult.put("requestTotal", perfData.getOrDefault("request-total", 0.0));
            perfResult.put("responseRate", perfData.getOrDefault("response-rate", 0.0));
            perfResult.put("requestLatencyAvg", perfData.getOrDefault("request-latency-avg", 0.0));
            perfResult.put("requestLatencyMax", perfData.getOrDefault("request-latency-max", 0.0));
            perfResult.put("connectionCount", perfData.getOrDefault("connection-count", 0.0));
            perfResult.put("connectionCreationRate", perfData.getOrDefault("connection-creation-rate", 0.0));
            perfResult.put("ioRatio", perfData.getOrDefault("io-ratio", 0.0));
            perfResult.put("ioWaitRatio", perfData.getOrDefault("io-wait-ratio", 0.0));
            perfResult.put("produceRateTotal", metricsSnapshotStore.latestDouble(clusterName, PRODUCE_RATE_TOTAL, clusterKey()));
            perfResult.put("consumeRateTotal", metricsSnapshotStore.latestDouble(clusterName, CONSUME_RATE_TOTAL, clusterKey()));

            try {
                Collection<Node> nodes = adminCall.await(
                        adminClient.describeCluster().nodes(), NODE_TIMEOUT_MS, "查询 Broker 节点数", clusterName);
                perfResult.put("brokerCount", (double) (nodes != null ? nodes.size() : 0));
            } catch (Exception e) {
                perfResult.put("brokerCount", 0.0);
            }

            try {
                LocalDateTime end = LocalDateTime.now(clock);
                LocalDateTime start = end.minusMinutes(1);
                // 原实现读取从未写入的位点指标，导致 estimatedMsgRate 恒为 0；
                // 改为读取实际采集的 topic_msg_rate 速率样本。
                List<MetricsSnapshot> rates = metricsSnapshotStore.range(
                        clusterName, TOPIC_MSG_RATE, null, start, end);
                if (!rates.isEmpty()) {
                    var first = rates.get(0).getMetricValue();
                    var last = rates.get(rates.size() - 1).getMetricValue();
                    perfResult.put("estimatedMsgRate", (last == null ? 0.0 : last) - (first == null ? 0.0 : first));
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

    /** Topic 生产者监控概览：各 Topic 的消息总量与生产速率 */
    public Map<String, Object> getProducerOverview(String clusterName, int minutes) {
        int window = Math.max(5, Math.min(minutes, 1440));
        LocalDateTime end = LocalDateTime.now(clock);
        LocalDateTime start = end.minusMinutes(window);

        Map<String, List<MetricsSnapshot>> rateByTopic = new LinkedHashMap<>();
        List<MetricsSnapshot> snapshots = metricsSnapshotStore.range(
                clusterName, TOPIC_MSG_RATE, null, start, end);
        for (MetricsSnapshot s : snapshots) {
            rateByTopic.computeIfAbsent(s.getMetricKey(), k -> new ArrayList<>()).add(s);
        }

        List<Map<String, Object>> topics = new ArrayList<>();
        long totalMessages = 0;
        int activeCount = 0;
        double totalRate = 0;

        try {
            for (TopicInfo t : topicModule.listTopics(clusterName, false)) {
                List<MetricsSnapshot> rates = rateByTopic.getOrDefault(topicKey(t.getName()),
                        Collections.emptyList());

                double latestRate = 0;
                double sumRate = 0;
                String lastActiveAt = null;
                for (MetricsSnapshot m : rates) {
                    double v = m.getMetricValue() == null ? 0 : m.getMetricValue();
                    latestRate = v;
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
                row.put("recentAdded", Math.round(sumRate));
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

    /** 获取指定 Topic 的活跃生产者状态；失败时返回 message 字段。 */
    public Map<String, Object> getTopicProducers(String clusterName, String topic) {
        List<Map<String, Object>> producers = new ArrayList<>();
        int partitionCount = 0;
        String message = null;

        try {
            Admin adminClient = adminService.getAdminClient(clusterName);
            TopicInfo detail = topicModule.getTopicDetail(clusterName, topic);

            List<TopicPartition> partitions = new ArrayList<>();
            if (detail != null && detail.getPartitions() != null) {
                partitionCount = detail.getPartitions().size();
                for (TopicInfo.PartitionInfo p : detail.getPartitions()) {
                    partitions.add(new TopicPartition(topic, p.getPartition()));
                }
            }

            if (!partitions.isEmpty()) {
                DescribeProducersResult describe = adminClient.describeProducers(partitions);
                for (TopicPartition tp : partitions) {
                    try {
                        DescribeProducersResult.PartitionProducerState state = adminCall.await(
                                describe.partitionResult(tp), READ_TIMEOUT_MS, "查询生产者状态", clusterName);
                        if (state == null || state.activeProducers() == null) {
                            continue;
                        }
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

    // ==================== typed 样本 seam ====================

    /**
     * 复用 {@link #getClusterHealth(String)} 的 Admin 调用与缓存，仅把结果弱转为 typed；
     * 不额外发起 Admin 往返，也不改变原 Map 方法（KCM 的 clusterId 缓存副作用保留在 KCM）。
     */
    @Override
    public HealthSample readHealthSample(String cluster) {
        return HealthSample.fromMap(getClusterHealth(cluster));
    }

    /** 复用 {@link #getPerformanceMetrics(String)} 的 Admin 调用，仅把嵌套 data 弱转为 typed。 */
    @Override
    public PerformanceSample readPerformanceSample(String cluster) {
        return PerformanceSample.fromMap(getPerformanceMetrics(cluster));
    }
}
