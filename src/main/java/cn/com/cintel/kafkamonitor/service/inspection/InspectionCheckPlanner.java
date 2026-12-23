package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.ClusterHealthSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.GroupLagSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.TopicSnapshot;
import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.CONSUMER_LAG_TOTAL;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.CONSUME_RATE_TOTAL;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.DISK_USAGE;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_CONN_COUNT;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_CONN_RATE;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_IO_RATIO;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_IO_WAIT_RATIO;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_LATENCY_AVG;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_LATENCY_MAX;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PRODUCE_RATE_TOTAL;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_CLUSTER;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_GROUP;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_PERF;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_TOPIC;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.RATE_WINDOW_HOURS;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.REBALANCE_WINDOW_HOURS;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.TRAFFIC_WINDOW_MINUTES;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.COLLECT_FAILED;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.FAIL;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.PASS;

/**
 * 29 项巡检推导纯核（ADR 0039）：纯静态、无 Spring / DB / 时钟依赖，只搬不改。
 *
 * <p>从 {@code InspectionService} 迁入四个 inspect* 方法、{@code ItemCtx} 与工具方法；
 * 状态判定沿用 {@link InspectionThreshold#evaluate(Double)} 与 {@link InspectionStatus#messageFor}，
 * 阈值、严重级别、文案与结果字段组装完全不变；不参与评分/封顶（{@link InspectionScorer}）。
 */
public final class InspectionCheckPlanner {

    /** RF 配置级检查的 Topic 数上限（避免巡检耗时过长） */
    public static final int MAX_RF_CONFIG_CHECK = 50;

    private InspectionCheckPlanner() {}

    /** 按配置表推导全部启用巡检项，结果顺序与迁入前一致（集群 → Topic → 消费组 → 性能）。 */
    public static List<InspectionItemResult> plan(InspectionObservation obs) {
        ItemCtx ictx = new ItemCtx(obs.configs());
        inspectCluster(obs, ictx);
        inspectTopic(obs, ictx);
        inspectGroup(obs, ictx);
        inspectPerformance(obs, ictx);
        return ictx.results();
    }

    private static Double metric(InspectionObservation obs, String type) {
        Map<String, Double> latest = obs.latestMetrics();
        return latest == null ? null : latest.get(type);
    }

    private static ClusterInspectionSnapshot snapshot(InspectionObservation obs) {
        return obs.snapshot() == null ? ClusterInspectionSnapshot.empty() : obs.snapshot();
    }

    // ==================================================================
    // 巡检项收集器（按配置判定状态、级别与阈值描述）
    // ==================================================================

    private static final class ItemCtx {

        private final Map<String, InspectionItemConfigView> cfgs;
        private final List<InspectionItemResult> out = new ArrayList<>();

        ItemCtx(Map<String, InspectionItemConfigView> cfgs) {
            this.cfgs = cfgs;
        }

        /** 数值型巡检项：metric 为已格式化的实测值展示串，value 为参与阈值判定的数值（null 视为采集失败） */
        void add(String category, String code, String metric, Double value,
                 String passMsg, String warnMsg, String failMsg, String cfMsg) {
            InspectionItemConfigView cfg = cfgs == null ? null : cfgs.get(code);
            if (cfg == null || !Boolean.TRUE.equals(cfg.getEnabled())) return;
            String status = cfg.getThreshold().evaluate(value);
            out.add(build(category, cfg, status, metric == null ? InspectionStatus.EMPTY_TEXT : metric,
                    InspectionStatus.messageFor(status, passMsg, warnMsg, failMsg, cfMsg)));
        }

        /** 数值型巡检项（自动格式化 metric = 值 + 单位） */
        void addNum(String category, String code, String unit, Double value,
                    String passMsg, String warnMsg, String failMsg, String cfMsg) {
            String metric = value == null ? InspectionStatus.EMPTY_TEXT : fmt1(value) + (unit == null ? "" : unit);
            add(category, code, metric, value, passMsg, warnMsg, failMsg, cfMsg);
        }

        /** 非数值型巡检项：状态由系统直接给出 */
        void addDirect(String category, String code, String metric, String status,
                       String passMsg, String warnMsg, String failMsg, String cfMsg) {
            InspectionItemConfigView cfg = cfgs == null ? null : cfgs.get(code);
            if (cfg == null || !Boolean.TRUE.equals(cfg.getEnabled())) return;
            String st = status == null ? COLLECT_FAILED : status;
            out.add(build(category, cfg, st, metric == null ? InspectionStatus.EMPTY_TEXT : metric,
                    InspectionStatus.messageFor(st, passMsg, warnMsg, failMsg, cfMsg)));
        }

        List<InspectionItemResult> results() {
            return out;
        }
    }

    private static InspectionItemResult build(String category, InspectionItemConfigView cfg, String status,
                                              String metricValue, String message) {
        return InspectionItemResult.builder()
                .category(category)
                .categoryName(cfg.getCategoryName() != null ? cfg.getCategoryName() : InspectionScorer.dimName(category))
                .itemCode(cfg.getItemCode())
                .itemName(cfg.getItemName())
                .severity(cfg.getSeverity())
                .threshold(cfg.getThresholdText())
                .metricValue(metricValue)
                .status(status)
                .message(message)
                .suggestion(PASS.equals(status) ? InspectionStatus.EMPTY_TEXT : cfg.getSuggestion())
                .build();
    }

    // ==================================================================
    // 维度一：集群与 Broker
    // ==================================================================

    private static void inspectCluster(InspectionObservation obs, ItemCtx ictx) {
        String cat = CAT_CLUSTER;
        List<String> nodes = obs.brokerStatuses();

        // 1. Broker 在线率
        if (nodes == null || nodes.isEmpty()) {
            ictx.add(cat, "CLUSTER_BROKER_ONLINE", "-", null, null, null, null, "未获取到 Broker 节点数据");
        } else {
            long online = nodes.stream().filter("online"::equals).count();
            long total = nodes.size();
            double ratio = online * 100.0 / total;
            String msg = online == total ? "全部 Broker 在线" : ("存在 " + (total - online) + " 个离线 Broker");
            ictx.add(cat, "CLUSTER_BROKER_ONLINE",
                    online + "/" + total + "（" + fmt1(ratio) + "%）", ratio,
                    msg, msg, msg, null);
        }

        ClusterHealthSnapshot h = snapshot(obs).getHealth();
        if (h == null || !h.isSuccess()) {
            ictx.addDirect(cat, "CLUSTER_CONTROLLER", "-", COLLECT_FAILED, null, null, null, "未获取到集群健康信息");
            ictx.addDirect(cat, "CLUSTER_ID", "-", COLLECT_FAILED, null, null, null, "未获取到集群健康信息");
            ictx.add(cat, "CLUSTER_UNDER_REPLICATED", "-", null, null, null, null, "未获取到集群健康信息");
            ictx.add(cat, "CLUSTER_OFFLINE_PARTITION", "-", null, null, null, null, "未获取到集群健康信息");
            ictx.add(cat, "CLUSTER_ISR_RATIO", "-", null, null, null, null, "未获取到集群健康信息");
        } else {
            // Controller
            int cid = h.getControllerId() == null ? -1 : h.getControllerId();
            String host = h.getControllerHost();
            String cidMetric = cid >= 0 ? ("Broker-" + cid + (host != null ? " (" + host + ")" : "")) : "无";
            ictx.addDirect(cat, "CLUSTER_CONTROLLER", cidMetric, cid >= 0 ? PASS : FAIL,
                    "Controller 选举正常", null, "当前集群无可用 Controller", null);

            // 集群 ID
            String clusterId = h.getClusterId();
            boolean idOk = clusterId != null && !clusterId.isBlank();
            ictx.addDirect(cat, "CLUSTER_ID", idOk ? clusterId : "-", idOk ? PASS : FAIL,
                    "集群标识正常", null, "未获取到集群 ID", null);

            // 副本不足分区
            int ur = h.getUnderReplicatedPartitions();
            ictx.addNum(cat, "CLUSTER_UNDER_REPLICATED", " 个", ur < 0 ? null : (double) ur,
                    "无副本不足分区", "存在 " + ur + " 个副本不足分区", "存在 " + ur + " 个副本不足分区",
                    "未获取到集群健康信息");

            // 离线分区
            int offline = h.getOfflinePartitions();
            ictx.addNum(cat, "CLUSTER_OFFLINE_PARTITION", " 个", offline < 0 ? null : (double) offline,
                    "无离线分区", null, "存在 " + offline + " 个离线分区，业务可能不可用",
                    "未获取到集群健康信息");

            // ISR 比例
            int totalRep = h.getTotalReplicas();
            int isr = h.getInSyncReplicas();
            if (totalRep <= 0) {
                ictx.add(cat, "CLUSTER_ISR_RATIO", "-", null, null, null, null, "未获取到副本数据");
            } else {
                double isrRatio = isr * 100.0 / totalRep;
                ictx.add(cat, "CLUSTER_ISR_RATIO",
                        fmt1(isrRatio) + "%（" + isr + "/" + totalRep + "）", isrRatio,
                        "副本同步状态良好", "存在副本未同步的情况", "存在副本未同步的情况", null);
            }
        }

        // 磁盘使用率（指标 disk_usage，由 MetricsCollectorService 采集）
        ictx.addNum(cat, "CLUSTER_DISK_USAGE", "%", metric(obs, DISK_USAGE),
                "存储使用率正常", "存储使用率偏高", "存储使用率偏高", "未采集到磁盘使用率指标");

        // 活跃告警（可用性参考项）
        int activeAlerts = obs.activeAlerts();
        if (activeAlerts < 0) {
            ictx.add(cat, "CLUSTER_ACTIVE_ALERTS", "-", null, null, null, null, "未获取到告警数据");
        } else {
            ictx.addNum(cat, "CLUSTER_ACTIVE_ALERTS", " 条", (double) activeAlerts,
                    "当前无活跃告警",
                    "当前存在 " + activeAlerts + " 条未恢复告警",
                    "当前存在 " + activeAlerts + " 条未恢复告警", null);
        }

        // 客户端连接数（指标 perf_conn_count，由 MetricsCollectorService 采集）
        ictx.addNum(cat, "CLUSTER_CONN_COUNT", " 个", metric(obs, PERF_CONN_COUNT),
                "连接数正常", "客户端连接数偏高，关注连接泄漏",
                "客户端连接数偏高，关注连接泄漏", "未采集到连接数指标");

        // 分区重分配进行中（失败在 port 内降级为 0）
        int reassigning = snapshot(obs).getReassignments();
        ictx.addNum(cat, "CLUSTER_REASSIGNMENT_ACTIVE", " 个", (double) reassigning,
                "无进行中的分区重分配",
                "有 " + reassigning + " 个分区正在重分配",
                "有 " + reassigning + " 个分区正在重分配", null);
    }

    // ==================================================================
    // 维度二：Topic 与副本
    // ==================================================================

    private static void inspectTopic(InspectionObservation obs, ItemCtx ictx) {
        String cat = CAT_TOPIC;
        List<TopicSnapshot> allTopics = snapshot(obs).getTopics();
        List<TopicSnapshot> topics = allTopics == null ? null : allTopics.stream()
                .filter(t -> !t.isInternal()).collect(Collectors.toList());

        // 1. 单副本 Topic
        if (topics == null) {
            ictx.add(cat, "TOPIC_SINGLE_REPLICA", "-", null, null, null, null, "未获取到 Topic 列表");
        } else {
            long single = topics.stream().filter(t -> t.getReplicationFactor() <= 1).count();
            ictx.addNum(cat, "TOPIC_SINGLE_REPLICA", " 个", (double) single,
                    "无单副本 Topic",
                    "存在 " + single + " 个单副本 Topic，存在单点故障风险",
                    "存在 " + single + " 个单副本 Topic，存在单点故障风险", null);
        }

        // 2. Topic 配置级风险（RF < min.insync.replicas、unclean 选举），一次遍历同取两项
        checkTopicConfigRisks(obs, ictx, topics);

        // 3. 内部 Topic 健康
        if (snapshot(obs).getPartitionIssues() == null) {
            ictx.add(cat, "TOPIC_INTERNAL_HEALTH", "-", null, null, null, null, "未获取到分区信息");
        } else {
            long internalBad = snapshot(obs).getPartitionIssues().stream()
                    .filter(p -> {
                        String t = p.getTopic();
                        return t != null && t.startsWith("__");
                    }).count();
            ictx.addNum(cat, "TOPIC_INTERNAL_HEALTH", " 个", (double) internalBad,
                    "内部 Topic 正常", null, "内部 Topic 存在 " + internalBad + " 个异常分区", null);
        }

        // 4. 无流量 Topic
        if (topics == null) {
            ictx.add(cat, "TOPIC_NO_TRAFFIC", "-", null, null, null, null, "未获取到 Topic 列表");
        } else {
            Map<String, Double> rateMap = obs.metricWindow() == null ? null : obs.metricWindow().topicPeakRates();
            if (rateMap == null) {
                ictx.add(cat, "TOPIC_NO_TRAFFIC", "-", null, null, null, null,
                        "近 " + TRAFFIC_WINDOW_MINUTES + " 分钟无速率采集数据");
            } else {
                long idle = topics.stream().filter(t -> {
                    Double r = rateMap.get(t.getName());
                    // 窗口内无采样点的 Topic 视为「数据未知」，不计入无流量，避免新建 Topic 与刚重启采集时误报
                    return r != null && r <= 0.0;
                }).count();
                ictx.addNum(cat, "TOPIC_NO_TRAFFIC", " 个", (double) idle,
                        "所有业务 Topic 均有流量", null,
                        "存在 " + idle + " 个近 " + TRAFFIC_WINDOW_MINUTES + " 分钟无流量的 Topic", null);
            }
        }

        // 5. 分区分布均衡性
        ClusterHealthSnapshot h = snapshot(obs).getHealth();
        Map<Integer, Integer> dist = h == null || !h.isSuccess() ? null : h.getLeaderDistribution();
        if (dist == null || dist.isEmpty()) {
            ictx.add(cat, "TOPIC_PARTITION_BALANCE", "-", null, null, null, null, "未获取到 Leader 分布");
        } else if (dist.size() < 2) {
            ictx.addDirect(cat, "TOPIC_PARTITION_BALANCE", "单 Broker", PASS,
                    "仅 1 个 Broker，无需均衡", null, null, null);
        } else {
            int max = Integer.MIN_VALUE, min = Integer.MAX_VALUE;
            long sum = 0;
            for (int c : dist.values()) {
                max = Math.max(max, c);
                min = Math.min(min, c);
                sum += c;
            }
            double avg = sum * 1.0 / dist.size();
            double dev = avg > 0 ? (max - min) * 100.0 / avg : 0;
            ictx.add(cat, "TOPIC_PARTITION_BALANCE",
                    "偏差 " + fmt1(dev) + "%（最多 " + max + " / 最少 " + min + "）", dev,
                    "Leader 分布较均衡", "Leader 分布存在倾斜", "Leader 分布存在倾斜", null);
        }
    }

    /**
     * Topic 配置级风险检查：RF &lt; min.insync.replicas、开启 unclean 选举。
     *
     * <p>两项检查共用一次 {@code getTopicDetail} 遍历（读取配置开销大），并受
     * {@link #MAX_RF_CONFIG_CHECK} 上限保护，避免巡检耗时失控。
     */
    private static void checkTopicConfigRisks(InspectionObservation obs, ItemCtx ictx, List<TopicSnapshot> topics) {
        String cat = CAT_TOPIC;
        String code = "TOPIC_RF_LT_MIN_ISR";
        String uncleanCode = "TOPIC_UNCLEAN_LEADER";

        if (topics == null) {
            ictx.add(cat, code, "-", null, null, null, null, "未获取到 Topic 列表");
            ictx.add(cat, uncleanCode, "-", null, null, null, null, "未获取到 Topic 列表");
            return;
        }
        if (topics.isEmpty()) {
            ictx.addDirect(cat, code, "无业务 Topic", PASS, "无业务 Topic", null, null, null);
            ictx.addDirect(cat, uncleanCode, "无业务 Topic", PASS, "无业务 Topic", null, null, null);
            return;
        }
        if (topics.size() > MAX_RF_CONFIG_CHECK) {
            String skipped = "共 " + topics.size() + " 个 Topic（超过检查上限 " + MAX_RF_CONFIG_CHECK + "）";
            ictx.addDirect(cat, code, skipped, COLLECT_FAILED,
                    null, null, null, "Topic 数量过多，为控制巡检耗时暂跳过配置级副本检查");
            ictx.addDirect(cat, uncleanCode, skipped, COLLECT_FAILED,
                    null, null, null, "Topic 数量过多，为控制巡检耗时暂跳过配置级选举检查");
            return;
        }

        List<String> risky = new ArrayList<>();
        List<String> unclean = new ArrayList<>();
        int failed = 0;

        // 一次性批量读取全部 Topic 配置（1 次 describeConfigs），替代逐 Topic 两次往返
        List<String> topicNames = new ArrayList<>();
        for (TopicSnapshot t : topics) {
            String name = t.getName();
            if (name != null) topicNames.add(name);
        }
        Map<String, Map<String, String>> configsByTopic = snapshot(obs).getTopicConfigs();
        if (configsByTopic == null) configsByTopic = Collections.emptyMap();

        for (TopicSnapshot t : topics) {
            String topicName = t.getName();
            if (topicName == null) continue;
            Map<String, String> configs = configsByTopic.get(topicName);
            if (configs == null) {
                failed++;
                continue;
            }
            int rf = t.getReplicationFactor();
            int minIsr = parseInt(configs.get("min.insync.replicas"), 1);
            if (rf < minIsr) {
                risky.add(topicName + "(RF=" + rf + "<min.ISR=" + minIsr + ")");
            }
            String uncleanCfg = configs.get("unclean.leader.election.enable");
            if (uncleanCfg != null && "true".equalsIgnoreCase(uncleanCfg.trim())) {
                unclean.add(topicName);
            }
        }
        int checked = topicNames.size() - failed;

        if (checked == 0) {
            ictx.addDirect(cat, code, "-", COLLECT_FAILED, null, null, null, "读取 Topic 配置失败");
            ictx.addDirect(cat, uncleanCode, "-", COLLECT_FAILED, null, null, null, "读取 Topic 配置失败");
            return;
        }
        String suffix = failed > 0 ? ("（" + failed + " 个读取失败）") : "";
        String riskyMsg = "存在 " + risky.size() + " 个 Topic 的副本因子低于 min.insync.replicas，可能导致写入不可用："
                + head(risky, 3);
        ictx.add(cat, code, risky.size() + " 个" + suffix, (double) risky.size(),
                "所有 Topic 的副本因子均不小于 min.insync.replicas", riskyMsg, riskyMsg, null);

        String uncleanMsg = "存在 " + unclean.size()
                + " 个 Topic 开启了 unclean.leader.election.enable，ISR 不足时会选出落后副本并丢失消息："
                + head(unclean, 3);
        ictx.add(cat, uncleanCode, unclean.size() + " 个" + suffix, (double) unclean.size(),
                "所有 Topic 均已关闭 unclean 选举", uncleanMsg, uncleanMsg, null);
    }

    // ==================================================================
    // 维度三：消费组与积压
    // ==================================================================

    private static void inspectGroup(InspectionObservation obs, ItemCtx ictx) {
        String cat = CAT_GROUP;
        List<GroupLagSnapshot> groups = snapshot(obs).getGroupLag();

        // 1. 总积压
        Double totalLag = metric(obs, CONSUMER_LAG_TOTAL);
        if (totalLag == null) {
            ictx.add(cat, "GROUP_TOTAL_LAG", "-", null, null, null, null, "未采集到总积压指标");
        } else {
            long lag = totalLag.longValue();
            ictx.add(cat, "GROUP_TOTAL_LAG", formatLong(lag) + " 条", totalLag,
                    "无消息积压", "存在消息积压共 " + formatLong(lag) + " 条",
                    "存在消息积压共 " + formatLong(lag) + " 条", null);
        }

        // 2. 单组最大积压
        if (groups == null) {
            ictx.add(cat, "GROUP_TOP_LAG", "-", null, null, null, null, "未获取到消费组数据");
        } else if (groups.isEmpty()) {
            ictx.addDirect(cat, "GROUP_TOP_LAG", "无消费组", PASS, "当前集群无消费组", null, null, null);
        } else {
            GroupLagSnapshot top = groups.stream()
                    .max((a, b) -> Long.compare(a.getTotalLag(), b.getTotalLag()))
                    .orElse(null);
            long maxLag = top == null ? 0 : top.getTotalLag();
            String groupId = top == null ? "-" : top.getGroupId();
            ictx.add(cat, "GROUP_TOP_LAG", formatLong(maxLag) + " 条（" + groupId + "）", (double) maxLag,
                    "各消费组积压正常", "消费组 " + groupId + " 积压较高", "消费组 " + groupId + " 积压较高", null);
        }

        // 3. 非 Stable 消费组
        if (groups == null) {
            ictx.add(cat, "GROUP_REBALANCE_ACTIVE", "-", null, null, null, null, "未获取到消费组数据");
        } else {
            long unstable = groups.stream()
                    .filter(g -> {
                        String s = g.getState();
                        return s != null && !"Stable".equalsIgnoreCase(s);
                    }).count();
            ictx.addNum(cat, "GROUP_REBALANCE_ACTIVE", " 个", (double) unstable,
                    "所有消费组状态稳定", null,
                    "存在 " + unstable + " 个消费组处于非 Stable 状态", null);
        }

        // 4. 无消费者但有积压
        if (groups == null) {
            ictx.add(cat, "GROUP_NO_CONSUMER_LAG", "-", null, null, null, null, "未获取到消费组数据");
        } else {
            long noConsumer = groups.stream()
                    .filter(g -> g.getTotalLag() > 0 && g.getMemberCount() == 0)
                    .count();
            ictx.addNum(cat, "GROUP_NO_CONSUMER_LAG", " 个", (double) noConsumer,
                    "无该情况", null, "存在 " + noConsumer + " 个消费组无在线消费者但仍有积压", null);
        }

        // 5. 消费速率是否明显落后于生产速率
        Double produceRate = metric(obs, PRODUCE_RATE_TOTAL);
        Double consumeRate = metric(obs, CONSUME_RATE_TOTAL);
        if (produceRate == null || consumeRate == null) {
            ictx.add(cat, "GROUP_CONSUME_SLOW", "-", null, null, null, null, "未采集到速率指标");
        } else if (produceRate <= 0) {
            ictx.addDirect(cat, "GROUP_CONSUME_SLOW", "无生产流量", PASS, "当前无生产流量，无需比对", null, null, null);
        } else {
            double ratio = consumeRate * 100.0 / produceRate;
            ictx.add(cat, "GROUP_CONSUME_SLOW",
                    fmt1(ratio) + "%（生产 " + fmt1(produceRate) + " / 消费 " + fmt1(consumeRate) + " 条/分）",
                    ratio,
                    "消费能力充足", "消费速率明显落后于生产速率", "消费速率明显落后于生产速率", null);
        }

        // 6. 近期是否发生过重平衡（稀疏事件统计，弥补「瞬时 state 抓不到重平衡」的盲区）
        int recentRebalance = obs.metricWindow() == null ? 0 : obs.metricWindow().distinctActiveRebalanceKeys();
        ictx.addNum(cat, "GROUP_REBALANCE_RECENT", " 个", (double) recentRebalance,
                "近 " + REBALANCE_WINDOW_HOURS + " 小时未发生重平衡",
                "近 " + REBALANCE_WINDOW_HOURS + " 小时有 " + recentRebalance + " 个消费组发生重平衡",
                "近 " + REBALANCE_WINDOW_HOURS + " 小时有 " + recentRebalance + " 个消费组发生重平衡", null);
    }

    // ==================================================================
    // 维度四：性能与稳定性
    // ==================================================================

    private static void inspectPerformance(InspectionObservation obs, ItemCtx ictx) {
        String cat = CAT_PERF;

        ictx.addNum(cat, "PERF_REQUEST_LATENCY_AVG", "ms", metric(obs, PERF_LATENCY_AVG),
                "请求延迟正常", "请求平均延迟偏高，关注 Broker 负载", "请求平均延迟偏高，关注 Broker 负载",
                "确认指标采集任务是否运行");

        ictx.addNum(cat, "PERF_REQUEST_LATENCY_MAX", "ms", metric(obs, PERF_LATENCY_MAX),
                "请求最大延迟正常", "出现较高的请求延迟峰值", "出现较高的请求延迟峰值",
                "确认指标采集任务是否运行");

        Double ioRatio = metric(obs, PERF_IO_RATIO);
        Double ioPct = ioRatio == null ? null : ioRatio * 100;
        ictx.addNum(cat, "PERF_NETWORK_IO", "%", ioPct,
                "网络 IO 比例正常", "网络 IO 比例偏高，关注网络带宽", "网络 IO 比例偏高，关注网络带宽",
                "确认指标采集任务是否运行");

        Double produceDrop = obs.metricWindow() == null ? null : obs.metricWindow().produceRateDrop();
        Double consumeDrop = obs.metricWindow() == null ? null : obs.metricWindow().consumeRateDrop();
        addRateDrop(ictx, cat, "PERF_PRODUCE_RATE", produceDrop);
        addRateDrop(ictx, cat, "PERF_CONSUME_RATE", consumeDrop);

        // IO 等待比例（指标 perf_io_wait_ratio 为 0~1 比例值）
        Double ioWait = metric(obs, PERF_IO_WAIT_RATIO);
        Double ioWaitPct = ioWait == null ? null : ioWait * 100;
        ictx.addNum(cat, "PERF_IO_WAIT", "%", ioWaitPct,
                "IO 等待比例正常", "IO 等待比例偏高，关注磁盘 IO 瓶颈", "IO 等待比例偏高，关注磁盘 IO 瓶颈",
                "确认指标采集任务是否运行");

        // 连接创建速率（频繁建连多为客户端未复用连接或 Broker 侧超时断开）
        ictx.addNum(cat, "PERF_CONN_RATE", " 次/分", metric(obs, PERF_CONN_RATE),
                "连接创建速率正常", "连接创建速率偏高，可能存在客户端频繁重连",
                "连接创建速率偏高，可能存在客户端频繁重连", "确认指标采集任务是否运行");
    }

    /** 速率突降项：与历史窗口内峰值比较的下降幅度 */
    private static void addRateDrop(ItemCtx ictx, String cat, String code, Double drop) {
        if (drop == null) {
            ictx.add(cat, code, "-", null, null, null, null, "历史数据不足，无法判断速率突降");
            return;
        }
        ictx.add(cat, code, "下降 " + fmt1(drop) + "%", drop,
                "速率平稳", "速率较近期峰值明显下降", "速率较近期峰值明显下降", null);
    }

    // ==================================================================
    // 工具方法
    // ==================================================================

    private static int parseInt(String s, int def) {
        if (s == null) return def;
        try {
            return Integer.parseInt(s.trim());
        } catch (Exception e) {
            return def;
        }
    }

    /** 保留 1 位小数 */
    private static String fmt1(double v) {
        return String.valueOf(Math.round(v * 10.0) / 10.0);
    }

    private static String formatLong(long v) {
        return String.format("%,d", v);
    }

    private static String head(List<String> list, int n) {
        if (list.size() <= n) return String.join(", ", list);
        return String.join(", ", list.subList(0, n)) + " 等";
    }
}
