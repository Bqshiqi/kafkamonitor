package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportSummary;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.InspectionItem;
import cn.com.cintel.kafkamonitor.entity.InspectionReport;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionItemRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionReportRepository;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * 巡检报告服务：手动/定时巡检、阈值配置驱动的判定、评分结论与结果落库。
 *
 * <p>覆盖「可用性」与「性能」两个方向，共 4 个维度：
 * 集群与 Broker(30%) / Topic 与副本(20%) / 消费组与积压(25%) / 性能与稳定性(25%)。
 *
 * <p>评分规则：单项 PASS=100 / WARN=60 / FAIL=0；采集失败(COLLECT_FAILED)不计入得分；
 * 维度得分取维度内可评分项的平均分；总分按维度权重加权；
 * 存在「严重」级失败项时总分封顶 74。
 *
 * <p>巡检项的启用开关、阈值、严重级别、处置建议来自 {@link InspectionConfigService}（页面可配），
 * 被禁用的巡检项不参与巡检与评分。
 */
@Service
public class InspectionService {

    private static final Logger log = LoggerFactory.getLogger(InspectionService.class);

    // ==================== 状态 ====================
    private static final String PASS = "PASS";
    private static final String WARN = "WARN";
    private static final String FAIL = "FAIL";
    private static final String COLLECT_FAILED = "COLLECT_FAILED";

    // ==================== 维度 ====================
    private static final String CAT_CLUSTER = "CLUSTER";
    private static final String CAT_TOPIC = "TOPIC";
    private static final String CAT_GROUP = "GROUP";
    private static final String CAT_PERF = "PERF";

    /** 维度定义：编码 / 名称 / 权重（系统固定值） */
    private record Dim(String code, String name, int weight) {}

    private static final List<Dim> DIMENSIONS = List.of(
            new Dim(CAT_CLUSTER, "集群与 Broker", 30),
            new Dim(CAT_TOPIC, "Topic 与副本", 20),
            new Dim(CAT_GROUP, "消费组与积压", 25),
            new Dim(CAT_PERF, "性能与稳定性", 25));

    private static final String SEV_CRITICAL = "严重";

    /** 严重级失败项触发总分封顶值 */
    private static final int CAP_SCORE = 74;

    /** RF 配置级检查的 Topic 数上限（避免巡检耗时过长） */
    private static final int MAX_RF_CONFIG_CHECK = 50;

    /** 无流量判定所取速率窗口（分钟） */
    private static final int TRAFFIC_WINDOW_MINUTES = 5;

    /** 速率突降所取历史窗口（小时） */
    private static final int RATE_WINDOW_HOURS = 2;

    /** 重平衡事件统计窗口（小时）：指标仅保留 24 小时，取 6 小时兼顾成本与召回 */
    private static final int REBALANCE_WINDOW_HOURS = 6;

    private static final DateTimeFormatter REPORT_NO_FMT = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");

    private final KafkaClusterManager clusterManager;
    private final BrokerNodeRepository brokerNodeRepository;
    private final MetricsSnapshotRepository metricsSnapshotRepository;
    private final AlertEventRepository alertEventRepository;
    private final InspectionReportRepository inspectionReportRepository;
    private final InspectionItemRepository inspectionItemRepository;
    private final InspectionConfigService configService;
    private final TransactionTemplate transactionTemplate;

    public InspectionService(KafkaClusterManager clusterManager,
                             BrokerNodeRepository brokerNodeRepository,
                             MetricsSnapshotRepository metricsSnapshotRepository,
                             AlertEventRepository alertEventRepository,
                             InspectionReportRepository inspectionReportRepository,
                             InspectionItemRepository inspectionItemRepository,
                             InspectionConfigService configService,
                             PlatformTransactionManager transactionManager) {
        this.clusterManager = clusterManager;
        this.brokerNodeRepository = brokerNodeRepository;
        this.metricsSnapshotRepository = metricsSnapshotRepository;
        this.alertEventRepository = alertEventRepository;
        this.inspectionReportRepository = inspectionReportRepository;
        this.inspectionItemRepository = inspectionItemRepository;
        this.configService = configService;
        // 报告与明细必须同一事务：避免「主表已提交、明细写失败」产生无明细的空报告
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    // ==================================================================
    // 入口
    // ==================================================================

    /** 执行一次巡检（不记录创建人） */
    public InspectionReportResult runInspection(String clusterName, String triggerType, String rangeType) {
        return runInspection(clusterName, triggerType, rangeType, null);
    }

    /**
     * 执行一次巡检并将结果落库归档。
     *
     * @param createdBy 触发人（定时任务传 SYSTEM 或 null）
     */
    public InspectionReportResult runInspection(String clusterName, String triggerType, String rangeType, String createdBy) {
        LocalDateTime start = LocalDateTime.now();
        Map<String, InspectionItemConfigView> cfgs = configService.loadConfigs();
        InspectionContext ctx = collect(clusterName);
        ItemCtx ictx = new ItemCtx(cfgs);

        inspectCluster(ctx, ictx);
        inspectTopic(ctx, ictx);
        inspectGroup(ctx, ictx);
        inspectPerformance(ctx, ictx);

        LocalDateTime end = LocalDateTime.now();
        InspectionReportResult result = buildReport(clusterName, triggerType, rangeType, start, end, ictx.results());
        persist(result, createdBy);
        return result;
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
            InspectionItemConfigView cfg = cfgs.get(code);
            if (cfg == null || !Boolean.TRUE.equals(cfg.getEnabled())) return;
            String status = cfg.getThreshold().evaluate(value);
            out.add(build(category, cfg, status, metric == null ? "-" : metric,
                    statusMsg(status, passMsg, warnMsg, failMsg, cfMsg)));
        }

        /** 数值型巡检项（自动格式化 metric = 值 + 单位） */
        void addNum(String category, String code, String unit, Double value,
                    String passMsg, String warnMsg, String failMsg, String cfMsg) {
            String metric = value == null ? "-" : fmt1(value) + (unit == null ? "" : unit);
            add(category, code, metric, value, passMsg, warnMsg, failMsg, cfMsg);
        }

        /** 非数值型巡检项：状态由系统直接给出 */
        void addDirect(String category, String code, String metric, String status,
                       String passMsg, String warnMsg, String failMsg, String cfMsg) {
            InspectionItemConfigView cfg = cfgs.get(code);
            if (cfg == null || !Boolean.TRUE.equals(cfg.getEnabled())) return;
            String st = status == null ? COLLECT_FAILED : status;
            out.add(build(category, cfg, st, metric == null ? "-" : metric,
                    statusMsg(st, passMsg, warnMsg, failMsg, cfMsg)));
        }

        List<InspectionItemResult> results() {
            return out;
        }

        private static String statusMsg(String status, String passMsg, String warnMsg, String failMsg, String cfMsg) {
            return switch (status) {
                case PASS -> nz(passMsg);
                case WARN -> nz(warnMsg);
                case FAIL -> nz(failMsg);
                default -> nz(cfMsg);
            };
        }

        private static String nz(String s) {
            return s == null ? "-" : s;
        }
    }

    private static InspectionItemResult build(String category, InspectionItemConfigView cfg, String status,
                                              String metricValue, String message) {
        return InspectionItemResult.builder()
                .category(category)
                .categoryName(cfg.getCategoryName() != null ? cfg.getCategoryName() : dimName(category))
                .itemCode(cfg.getItemCode())
                .itemName(cfg.getItemName())
                .severity(cfg.getSeverity())
                .threshold(cfg.getThresholdText())
                .metricValue(metricValue)
                .status(status)
                .message(message)
                .suggestion(PASS.equals(status) ? "-" : cfg.getSuggestion())
                .build();
    }

    // ==================================================================
    // 落库与查询
    // ==================================================================

    /**
     * 将巡检结果落库归档（同一事务写入报告与明细）。
     *
     * <p>失败时整批回滚并记录 error 日志，不影响巡检结果返回；不会残留「有报告、无明细」的脏数据。
     */
    private void persist(InspectionReportResult r, String createdBy) {
        try {
            transactionTemplate.executeWithoutResult(status -> {
                InspectionReport entity = InspectionReport.builder()
                        .reportNo(r.getReportNo())
                        .clusterName(r.getClusterName())
                        .score(r.getScore())
                        .grade(r.getGrade())
                        .gradeName(r.getGradeName())
                        .totalItems(r.getTotalItems())
                        .passedCount(r.getPassedCount())
                        .warnCount(r.getWarnCount())
                        .failedCount(r.getFailedCount())
                        .collectFailedCount(r.getCollectFailedCount())
                        .triggerType(r.getTriggerType())
                        .rangeType(r.getRangeType())
                        .capped(r.isCapped())
                        .durationMs(r.getDurationMs())
                        .startTime(r.getStartTime())
                        .endTime(r.getEndTime())
                        .createdBy(createdBy)
                        .createdAt(LocalDateTime.now())
                        .build();
                entity = inspectionReportRepository.save(entity);
                r.setId(entity.getId());

                List<InspectionItem> rows = new ArrayList<>();
                if (r.getDimensions() != null) {
                    for (InspectionDimensionResult d : r.getDimensions()) {
                        if (d.getItems() == null) continue;
                        for (InspectionItemResult i : d.getItems()) {
                            rows.add(InspectionItem.builder()
                                    .reportId(entity.getId())
                                    .category(i.getCategory())
                                    .categoryName(i.getCategoryName())
                                    .itemCode(i.getItemCode())
                                    .itemName(i.getItemName())
                                    .status(i.getStatus())
                                    .metricValue(i.getMetricValue())
                                    .threshold(i.getThreshold())
                                    .severity(i.getSeverity())
                                    .message(i.getMessage())
                                    .suggestion(i.getSuggestion())
                                    .build());
                        }
                    }
                }
                inspectionItemRepository.saveAll(rows);
            });
        } catch (Exception e) {
            // 回滚后主键已失效，清掉以免调用方误以为已归档
            r.setId(null);
            log.error("巡检报告落库失败（已回滚，报告与明细均未保存）: {}", e.getMessage(), e);
        }
    }

    /** 历史报告分页（date 为空则查全部，按创建时间倒序） */
    public Page<InspectionReportSummary> listReports(String clusterName, LocalDate date, int page, int size) {
        Pageable pageable = PageRequest.of(Math.max(page, 0), Math.min(Math.max(size, 1), 100),
                Sort.by(Sort.Direction.DESC, "createdAt"));
        Page<InspectionReport> p;
        if (date != null) {
            p = inspectionReportRepository.findByClusterNameAndCreatedAtBetweenOrderByCreatedAtDesc(
                    clusterName, date.atStartOfDay(), date.plusDays(1).atStartOfDay(), pageable);
        } else {
            p = inspectionReportRepository.findByClusterNameOrderByCreatedAtDesc(clusterName, pageable);
        }
        return p.map(this::toSummary);
    }

    /** 某天全部报告（当天汇总） */
    public List<InspectionReportSummary> listReportsOfDay(String clusterName, LocalDate date) {
        return inspectionReportRepository.findByClusterNameAndCreatedAtBetweenOrderByCreatedAtDesc(
                        clusterName, date.atStartOfDay(), date.plusDays(1).atStartOfDay())
                .stream().map(this::toSummary).collect(Collectors.toList());
    }

    /** 报告详情（重建维度与明细） */
    public InspectionReportResult getReportDetail(Long id) {
        InspectionReport r = inspectionReportRepository.findById(id).orElse(null);
        if (r == null) return null;

        List<InspectionItemResult> items = inspectionItemRepository.findByReportIdOrderByCategoryAscIdAsc(id)
                .stream()
                .map(i -> InspectionItemResult.builder()
                        .category(i.getCategory())
                        .categoryName(i.getCategoryName())
                        .itemCode(i.getItemCode())
                        .itemName(i.getItemName())
                        .status(i.getStatus())
                        .metricValue(i.getMetricValue())
                        .threshold(i.getThreshold())
                        .severity(i.getSeverity())
                        .message(i.getMessage())
                        .suggestion(i.getSuggestion())
                        .build())
                .collect(Collectors.toList());

        return InspectionReportResult.builder()
                .id(r.getId())
                .reportNo(r.getReportNo())
                .clusterName(r.getClusterName())
                .score(nvl(r.getScore()))
                .grade(r.getGrade())
                .gradeName(r.getGradeName())
                .totalItems(nvl(r.getTotalItems()))
                .passedCount(nvl(r.getPassedCount()))
                .warnCount(nvl(r.getWarnCount()))
                .failedCount(nvl(r.getFailedCount()))
                .collectFailedCount(nvl(r.getCollectFailedCount()))
                .triggerType(r.getTriggerType())
                .rangeType(r.getRangeType())
                .startTime(r.getStartTime())
                .endTime(r.getEndTime())
                .durationMs(r.getDurationMs() == null ? 0L : r.getDurationMs())
                .capped(Boolean.TRUE.equals(r.getCapped()))
                .dimensions(aggregateDimensions(items))
                .build();
    }

    /** 删除报告及其明细 */
    @Transactional
    public boolean deleteReport(Long id) {
        if (!inspectionReportRepository.existsById(id)) return false;
        inspectionItemRepository.deleteByReportId(id);
        inspectionReportRepository.deleteById(id);
        return true;
    }

    private InspectionReportSummary toSummary(InspectionReport r) {
        return InspectionReportSummary.builder()
                .id(r.getId())
                .reportNo(r.getReportNo())
                .clusterName(r.getClusterName())
                .score(nvl(r.getScore()))
                .grade(r.getGrade())
                .gradeName(r.getGradeName())
                .totalItems(nvl(r.getTotalItems()))
                .passedCount(nvl(r.getPassedCount()))
                .warnCount(nvl(r.getWarnCount()))
                .failedCount(nvl(r.getFailedCount()))
                .collectFailedCount(nvl(r.getCollectFailedCount()))
                .triggerType(r.getTriggerType())
                .createdAt(r.getCreatedAt())
                .build();
    }

    private static int nvl(Integer v) {
        return v == null ? 0 : v;
    }

    // ==================================================================
    // 数据采集（一次性拉取共享数据）
    // ==================================================================

    private static final class InspectionContext {
        String cluster;
        List<BrokerNode> nodes = Collections.emptyList();
        Map<String, Object> health;
        boolean healthOk;
        List<Map<String, Object>> nonInternalTopics;
        List<Map<String, Object>> partitionIssues;
        List<Map<String, Object>> groupLag;
        int activeAlerts;
    }

    @SuppressWarnings("unchecked")
    private InspectionContext collect(String cluster) {
        InspectionContext ctx = new InspectionContext();
        ctx.cluster = cluster;

        try {
            ctx.nodes = brokerNodeRepository.findByClusterName(cluster);
        } catch (Exception e) {
            log.debug("巡检获取节点失败: {}", e.getMessage());
        }
        try {
            Map<String, Object> h = clusterManager.getClusterHealth(cluster);
            if (h != null && Boolean.TRUE.equals(h.get("success"))) {
                ctx.health = h;
                ctx.healthOk = true;
            }
        } catch (Exception e) {
            log.debug("巡检获取集群健康失败: {}", e.getMessage());
        }
        try {
            Map<String, Object> overview = clusterManager.getTopicsOverview(cluster);
            if (overview != null && overview.get("topics") instanceof List) {
                List<Map<String, Object>> topics = (List<Map<String, Object>>) overview.get("topics");
                ctx.nonInternalTopics = topics.stream()
                        .filter(t -> !Boolean.TRUE.equals(t.get("internal")))
                        .collect(Collectors.toList());
            }
        } catch (Exception e) {
            log.debug("巡检获取 Topic 概览失败: {}", e.getMessage());
        }
        try {
            ctx.partitionIssues = clusterManager.getPartitionIssues(cluster);
        } catch (Exception e) {
            log.debug("巡检获取分区问题失败: {}", e.getMessage());
        }
        try {
            ctx.groupLag = clusterManager.getConsumerLagForChart(cluster);
        } catch (Exception e) {
            log.debug("巡检获取消费组 Lag 失败: {}", e.getMessage());
        }
        try {
            ctx.activeAlerts = (int) alertEventRepository.countByClusterNameAndStatus(cluster, "FIRING");
        } catch (Exception e) {
            log.debug("巡检获取告警失败: {}", e.getMessage());
            ctx.activeAlerts = -1;
        }
        return ctx;
    }

    // ==================================================================
    // 维度一：集群与 Broker
    // ==================================================================

    private void inspectCluster(InspectionContext ctx, ItemCtx ictx) {
        String cat = CAT_CLUSTER;

        // 1. Broker 在线率
        if (ctx.nodes.isEmpty()) {
            ictx.add(cat, "CLUSTER_BROKER_ONLINE", "-", null, null, null, null, "未获取到 Broker 节点数据");
        } else {
            long online = ctx.nodes.stream().filter(n -> "online".equals(n.getStatus())).count();
            long total = ctx.nodes.size();
            double ratio = online * 100.0 / total;
            String msg = online == total ? "全部 Broker 在线" : ("存在 " + (total - online) + " 个离线 Broker");
            ictx.add(cat, "CLUSTER_BROKER_ONLINE",
                    online + "/" + total + "（" + fmt1(ratio) + "%）", ratio,
                    msg, msg, msg, null);
        }

        if (!ctx.healthOk) {
            ictx.addDirect(cat, "CLUSTER_CONTROLLER", "-", COLLECT_FAILED, null, null, null, "未获取到集群健康信息");
            ictx.addDirect(cat, "CLUSTER_ID", "-", COLLECT_FAILED, null, null, null, "未获取到集群健康信息");
            ictx.add(cat, "CLUSTER_UNDER_REPLICATED", "-", null, null, null, null, "未获取到集群健康信息");
            ictx.add(cat, "CLUSTER_OFFLINE_PARTITION", "-", null, null, null, null, "未获取到集群健康信息");
            ictx.add(cat, "CLUSTER_ISR_RATIO", "-", null, null, null, null, "未获取到集群健康信息");
        } else {
            Map<String, Object> h = ctx.health;

            // Controller
            int cid = intVal(h.get("controllerId"), -1);
            String host = str(h.get("controllerHost"));
            String cidMetric = cid >= 0 ? ("Broker-" + cid + (host != null ? " (" + host + ")" : "")) : "无";
            ictx.addDirect(cat, "CLUSTER_CONTROLLER", cidMetric, cid >= 0 ? PASS : FAIL,
                    "Controller 选举正常", null, "当前集群无可用 Controller", null);

            // 集群 ID
            String clusterId = str(h.get("clusterId"));
            boolean idOk = clusterId != null && !clusterId.isBlank();
            ictx.addDirect(cat, "CLUSTER_ID", idOk ? clusterId : "-", idOk ? PASS : FAIL,
                    "集群标识正常", null, "未获取到集群 ID", null);

            // 副本不足分区
            int ur = intVal(h.get("underReplicatedPartitions"), -1);
            ictx.addNum(cat, "CLUSTER_UNDER_REPLICATED", " 个", ur < 0 ? null : (double) ur,
                    "无副本不足分区", "存在 " + ur + " 个副本不足分区", "存在 " + ur + " 个副本不足分区",
                    "未获取到集群健康信息");

            // 离线分区
            int offline = intVal(h.get("offlinePartitions"), -1);
            ictx.addNum(cat, "CLUSTER_OFFLINE_PARTITION", " 个", offline < 0 ? null : (double) offline,
                    "无离线分区", null, "存在 " + offline + " 个离线分区，业务可能不可用",
                    "未获取到集群健康信息");

            // ISR 比例
            int totalRep = intVal(h.get("totalReplicas"), 0);
            int isr = intVal(h.get("inSyncReplicas"), 0);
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
        Double disk = latestMetric(ctx.cluster, "disk_usage", "cluster");
        ictx.addNum(cat, "CLUSTER_DISK_USAGE", "%", disk,
                "存储使用率正常", "存储使用率偏高", "存储使用率偏高", "未采集到磁盘使用率指标");

        // 活跃告警（可用性参考项）
        if (ctx.activeAlerts < 0) {
            ictx.add(cat, "CLUSTER_ACTIVE_ALERTS", "-", null, null, null, null, "未获取到告警数据");
        } else {
            ictx.addNum(cat, "CLUSTER_ACTIVE_ALERTS", " 条", (double) ctx.activeAlerts,
                    "当前无活跃告警",
                    "当前存在 " + ctx.activeAlerts + " 条未恢复告警",
                    "当前存在 " + ctx.activeAlerts + " 条未恢复告警", null);
        }

        // 客户端连接数（指标 perf_conn_count，由 MetricsCollectorService 采集）
        ictx.addNum(cat, "CLUSTER_CONN_COUNT", " 个",
                latestMetric(ctx.cluster, "perf_conn_count", "cluster"),
                "连接数正常", "客户端连接数偏高，关注连接泄漏",
                "客户端连接数偏高，关注连接泄漏", "未采集到连接数指标");

        // 分区重分配进行中
        try {
            int reassigning = clusterManager.listPartitionReassignments(ctx.cluster).size();
            ictx.addNum(cat, "CLUSTER_REASSIGNMENT_ACTIVE", " 个", (double) reassigning,
                    "无进行中的分区重分配",
                    "有 " + reassigning + " 个分区正在重分配",
                    "有 " + reassigning + " 个分区正在重分配", null);
        } catch (Exception e) {
            ictx.add(cat, "CLUSTER_REASSIGNMENT_ACTIVE", "-", null, null, null, null,
                    "未获取到分区重分配状态");
        }
    }

    // ==================================================================
    // 维度二：Topic 与副本
    // ==================================================================

    private void inspectTopic(InspectionContext ctx, ItemCtx ictx) {
        String cat = CAT_TOPIC;
        List<Map<String, Object>> topics = ctx.nonInternalTopics;

        // 1. 单副本 Topic
        if (topics == null) {
            ictx.add(cat, "TOPIC_SINGLE_REPLICA", "-", null, null, null, null, "未获取到 Topic 列表");
        } else {
            long single = topics.stream().filter(t -> intVal(t.get("replicationFactor"), 1) <= 1).count();
            ictx.addNum(cat, "TOPIC_SINGLE_REPLICA", " 个", (double) single,
                    "无单副本 Topic",
                    "存在 " + single + " 个单副本 Topic，存在单点故障风险",
                    "存在 " + single + " 个单副本 Topic，存在单点故障风险", null);
        }

        // 2. Topic 配置级风险（RF < min.insync.replicas、unclean 选举），一次遍历同取两项
        checkTopicConfigRisks(ctx, ictx, topics);

        // 3. 内部 Topic 健康
        if (ctx.partitionIssues == null) {
            ictx.add(cat, "TOPIC_INTERNAL_HEALTH", "-", null, null, null, null, "未获取到分区信息");
        } else {
            long internalBad = ctx.partitionIssues.stream()
                    .filter(p -> {
                        String t = str(p.get("topic"));
                        return t != null && t.startsWith("__");
                    }).count();
            ictx.addNum(cat, "TOPIC_INTERNAL_HEALTH", " 个", (double) internalBad,
                    "内部 Topic 正常", null, "内部 Topic 存在 " + internalBad + " 个异常分区", null);
        }

        // 4. 无流量 Topic
        if (topics == null) {
            ictx.add(cat, "TOPIC_NO_TRAFFIC", "-", null, null, null, null, "未获取到 Topic 列表");
        } else {
            Map<String, Double> rateMap = windowMaxMetric(ctx.cluster, "topic_msg_rate", "topic-", TRAFFIC_WINDOW_MINUTES);
            if (rateMap == null) {
                ictx.add(cat, "TOPIC_NO_TRAFFIC", "-", null, null, null, null,
                        "近 " + TRAFFIC_WINDOW_MINUTES + " 分钟无速率采集数据");
            } else {
                long idle = topics.stream().filter(t -> {
                    Double r = rateMap.get(str(t.get("name")));
                    // 窗口内无采样点的 Topic 视为「数据未知」，不计入无流量，避免新建 Topic 与刚重启采集时误报
                    return r != null && r <= 0.0;
                }).count();
                ictx.addNum(cat, "TOPIC_NO_TRAFFIC", " 个", (double) idle,
                        "所有业务 Topic 均有流量", null,
                        "存在 " + idle + " 个近 " + TRAFFIC_WINDOW_MINUTES + " 分钟无流量的 Topic", null);
            }
        }

        // 5. 分区分布均衡性
        if (!ctx.healthOk || ctx.health == null) {
            ictx.add(cat, "TOPIC_PARTITION_BALANCE", "-", null, null, null, null, "未获取到 Leader 分布");
        } else {
            Object distObj = ctx.health.get("leaderDistribution");
            Map<?, ?> dist = distObj instanceof Map ? (Map<?, ?>) distObj : null;
            if (dist == null || dist.isEmpty()) {
                ictx.add(cat, "TOPIC_PARTITION_BALANCE", "-", null, null, null, null, "未获取到 Leader 分布");
            } else if (dist.size() < 2) {
                ictx.addDirect(cat, "TOPIC_PARTITION_BALANCE", "单 Broker", PASS,
                        "仅 1 个 Broker，无需均衡", null, null, null);
            } else {
                int max = Integer.MIN_VALUE, min = Integer.MAX_VALUE;
                long sum = 0;
                for (Object v : dist.values()) {
                    int c = v instanceof Number ? ((Number) v).intValue() : 0;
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
    }

    /**
     * Topic 配置级风险检查：RF &lt; min.insync.replicas、开启 unclean 选举。
     *
     * <p>两项检查共用一次 {@code getTopicDetail} 遍历（读取配置开销大），并受
     * {@link #MAX_RF_CONFIG_CHECK} 上限保护，避免巡检耗时失控。
     */
    private void checkTopicConfigRisks(InspectionContext ctx, ItemCtx ictx, List<Map<String, Object>> topics) {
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
        for (Map<String, Object> t : topics) {
            String name = str(t.get("name"));
            if (name != null) topicNames.add(name);
        }
        Map<String, Map<String, String>> configsByTopic =
                clusterManager.getTopicsConfigs(ctx.cluster, topicNames);

        for (Map<String, Object> t : topics) {
            String topicName = str(t.get("name"));
            if (topicName == null) continue;
            Map<String, String> configs = configsByTopic.get(topicName);
            if (configs == null) {
                failed++;
                continue;
            }
            int rf = intVal(t.get("replicationFactor"), 1);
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

    private void inspectGroup(InspectionContext ctx, ItemCtx ictx) {
        String cat = CAT_GROUP;
        List<Map<String, Object>> groups = ctx.groupLag;

        // 1. 总积压
        Double totalLag = latestMetric(ctx.cluster, "consumer_lag_total", "cluster");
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
            Map<String, Object> top = groups.stream()
                    .max((a, b) -> Long.compare(longVal(a.get("totalLag")), longVal(b.get("totalLag"))))
                    .orElse(null);
            long maxLag = top == null ? 0 : longVal(top.get("totalLag"));
            String groupId = top == null ? "-" : str(top.get("groupId"));
            ictx.add(cat, "GROUP_TOP_LAG", formatLong(maxLag) + " 条（" + groupId + "）", (double) maxLag,
                    "各消费组积压正常", "消费组 " + groupId + " 积压较高", "消费组 " + groupId + " 积压较高", null);
        }

        // 3. 非 Stable 消费组
        if (groups == null) {
            ictx.add(cat, "GROUP_REBALANCE_ACTIVE", "-", null, null, null, null, "未获取到消费组数据");
        } else {
            long unstable = groups.stream()
                    .filter(g -> {
                        String s = str(g.get("state"));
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
                    .filter(g -> longVal(g.get("totalLag")) > 0 && intVal(g.get("memberCount"), 0) == 0)
                    .count();
            ictx.addNum(cat, "GROUP_NO_CONSUMER_LAG", " 个", (double) noConsumer,
                    "无该情况", null, "存在 " + noConsumer + " 个消费组无在线消费者但仍有积压", null);
        }

        // 5. 消费速率是否明显落后于生产速率
        Double produceRate = latestMetric(ctx.cluster, "produce_rate_total", "cluster");
        Double consumeRate = latestMetric(ctx.cluster, "consume_rate_total", "cluster");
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
        Integer recentRebalance = recentRebalanceGroups(ctx.cluster);
        if (recentRebalance == null) {
            ictx.add(cat, "GROUP_REBALANCE_RECENT", "-", null, null, null, null,
                    "未采集到重平衡事件数据");
        } else {
            ictx.addNum(cat, "GROUP_REBALANCE_RECENT", " 个", (double) recentRebalance,
                    "近 " + REBALANCE_WINDOW_HOURS + " 小时未发生重平衡",
                    "近 " + REBALANCE_WINDOW_HOURS + " 小时有 " + recentRebalance + " 个消费组发生重平衡",
                    "近 " + REBALANCE_WINDOW_HOURS + " 小时有 " + recentRebalance + " 个消费组发生重平衡", null);
        }
    }

    // ==================================================================
    // 维度四：性能与稳定性
    // ==================================================================

    private void inspectPerformance(InspectionContext ctx, ItemCtx ictx) {
        String cat = CAT_PERF;

        ictx.addNum(cat, "PERF_REQUEST_LATENCY_AVG", "ms",
                latestMetric(ctx.cluster, "perf_latency_avg", "cluster"),
                "请求延迟正常", "请求平均延迟偏高，关注 Broker 负载", "请求平均延迟偏高，关注 Broker 负载",
                "确认指标采集任务是否运行");

        ictx.addNum(cat, "PERF_REQUEST_LATENCY_MAX", "ms",
                latestMetric(ctx.cluster, "perf_latency_max", "cluster"),
                "请求最大延迟正常", "出现较高的请求延迟峰值", "出现较高的请求延迟峰值",
                "确认指标采集任务是否运行");

        Double ioRatio = latestMetric(ctx.cluster, "perf_io_ratio", "cluster");
        Double ioPct = ioRatio == null ? null : ioRatio * 100;
        ictx.addNum(cat, "PERF_NETWORK_IO", "%", ioPct,
                "网络 IO 比例正常", "网络 IO 比例偏高，关注网络带宽", "网络 IO 比例偏高，关注网络带宽",
                "确认指标采集任务是否运行");

        addRateDrop(ctx, ictx, cat, "PERF_PRODUCE_RATE", "produce_rate_total");
        addRateDrop(ctx, ictx, cat, "PERF_CONSUME_RATE", "consume_rate_total");

        // IO 等待比例（指标 perf_io_wait_ratio 为 0~1 比例值）
        Double ioWait = latestMetric(ctx.cluster, "perf_io_wait_ratio", "cluster");
        Double ioWaitPct = ioWait == null ? null : ioWait * 100;
        ictx.addNum(cat, "PERF_IO_WAIT", "%", ioWaitPct,
                "IO 等待比例正常", "IO 等待比例偏高，关注磁盘 IO 瓶颈", "IO 等待比例偏高，关注磁盘 IO 瓶颈",
                "确认指标采集任务是否运行");

        // 连接创建速率（频繁建连多为客户端未复用连接或 Broker 侧超时断开）
        ictx.addNum(cat, "PERF_CONN_RATE", " 次/分",
                latestMetric(ctx.cluster, "perf_conn_rate", "cluster"),
                "连接创建速率正常", "连接创建速率偏高，可能存在客户端频繁重连",
                "连接创建速率偏高，可能存在客户端频繁重连", "确认指标采集任务是否运行");
    }

    /** 速率突降项：与历史窗口内峰值比较的下降幅度 */
    private void addRateDrop(InspectionContext ctx, ItemCtx ictx, String cat, String code, String metricType) {
        Double drop = rateDropPercent(ctx.cluster, metricType);
        if (drop == null) {
            ictx.add(cat, code, "-", null, null, null, null, "历史数据不足，无法判断速率突降");
            return;
        }
        ictx.add(cat, code, "下降 " + fmt1(drop) + "%", drop,
                "速率平稳", "速率较近期峰值明显下降", "速率较近期峰值明显下降", null);
    }

    // ==================================================================
    // 评分与报告组装
    // ==================================================================

    private InspectionReportResult buildReport(String cluster, String triggerType, String rangeType,
                                               LocalDateTime start, LocalDateTime end,
                                               List<InspectionItemResult> items) {
        List<InspectionDimensionResult> dims = aggregateDimensions(items);

        double weightedSum = 0, weightSum = 0;
        for (InspectionDimensionResult d : dims) {
            boolean scorable = (d.getPassedCount() + d.getWarnCount() + d.getFailedCount()) > 0;
            if (!scorable) continue;
            weightedSum += d.getScore() * (double) d.getWeight();
            weightSum += d.getWeight();
        }
        int score = weightSum > 0 ? (int) Math.round(weightedSum / weightSum) : 0;

        boolean capped = false;
        boolean criticalFail = items.stream()
                .anyMatch(i -> SEV_CRITICAL.equals(i.getSeverity()) && FAIL.equals(i.getStatus()));
        if (criticalFail && score > CAP_SCORE) {
            score = CAP_SCORE;
            capped = true;
        }

        int passedCount = (int) items.stream().filter(i -> PASS.equals(i.getStatus())).count();
        int warnCount = (int) items.stream().filter(i -> WARN.equals(i.getStatus())).count();
        int failedCount = (int) items.stream().filter(i -> FAIL.equals(i.getStatus())).count();
        int collectFailedCount = items.size() - passedCount - warnCount - failedCount;

        return InspectionReportResult.builder()
                .reportNo("INS-" + start.format(REPORT_NO_FMT))
                .clusterName(cluster)
                .score(score)
                .grade(gradeCode(score))
                .gradeName(gradeName(score))
                .totalItems(items.size())
                .passedCount(passedCount)
                .warnCount(warnCount)
                .failedCount(failedCount)
                .collectFailedCount(collectFailedCount)
                .triggerType(triggerType)
                .rangeType(rangeType)
                .startTime(start)
                .endTime(end)
                .durationMs(java.time.Duration.between(start, end).toMillis())
                .capped(capped)
                .dimensions(dims)
                .build();
    }

    /** 按维度聚合巡检项，计算维度得分与计数（采集失败项不计入得分） */
    private List<InspectionDimensionResult> aggregateDimensions(List<InspectionItemResult> items) {
        List<InspectionDimensionResult> dims = new ArrayList<>();
        for (Dim d : DIMENSIONS) {
            List<InspectionItemResult> catItems = items.stream()
                    .filter(i -> d.code().equals(i.getCategory()))
                    .collect(Collectors.toList());
            if (catItems.isEmpty()) continue;

            int passed = 0, warn = 0, failed = 0, collectFailed = 0, sum = 0, scorable = 0;
            for (InspectionItemResult i : catItems) {
                switch (i.getStatus()) {
                    case PASS -> { passed++; sum += 100; scorable++; }
                    case WARN -> { warn++; sum += 60; scorable++; }
                    case FAIL -> { failed++; scorable++; }
                    default -> collectFailed++;
                }
            }
            int dimScore = scorable > 0 ? (int) Math.round(sum * 1.0 / scorable) : 0;
            dims.add(InspectionDimensionResult.builder()
                    .code(d.code()).name(d.name()).weight(d.weight())
                    .score(dimScore).grade(gradeCode(dimScore))
                    .totalItems(catItems.size())
                    .passedCount(passed).warnCount(warn).failedCount(failed).collectFailedCount(collectFailed)
                    .items(catItems)
                    .build());
        }
        return dims;
    }

    // ==================================================================
    // 工具方法
    // ==================================================================

    private static String dimName(String code) {
        for (Dim d : DIMENSIONS) {
            if (d.code().equals(code)) return d.name();
        }
        return code;
    }

    private static String gradeCode(int score) {
        if (score >= 90) return "EXCELLENT";
        if (score >= 75) return "GOOD";
        if (score >= 60) return "WARN";
        return "DANGER";
    }

    private static String gradeName(int score) {
        if (score >= 90) return "优秀";
        if (score >= 75) return "良好";
        if (score >= 60) return "警告";
        return "危险";
    }

    /** 取某指标最近一条快照值 */
    private Double latestMetric(String cluster, String type, String key) {
        try {
            MetricsSnapshot s = metricsSnapshotRepository
                    .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(cluster, type, key);
            return s != null ? s.getMetricValue() : null;
        } catch (Exception e) {
            log.debug("读取指标 {}/{} 失败: {}", type, key, e.getMessage());
            return null;
        }
    }

    /**
     * 取近 N 分钟内某指标按 metricKey 分组的最大值。
     * keyPrefix 会从 metricKey 前缀中剥离（如 "topic-"）。
     *
     * @return null 表示窗口内无数据（采集不可用）
     */
    private Map<String, Double> windowMaxMetric(String cluster, String type, String keyPrefix, int minutes) {
        try {
            LocalDateTime end = LocalDateTime.now();
            LocalDateTime start = end.minusMinutes(minutes);
            List<MetricsSnapshot> rows = metricsSnapshotRepository
                    .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(cluster, type, start, end);
            if (rows.isEmpty()) return null;
            Map<String, Double> map = new HashMap<>();
            for (MetricsSnapshot s : rows) {
                String k = s.getMetricKey();
                if (k == null) continue;
                if (keyPrefix != null && k.startsWith(keyPrefix)) {
                    k = k.substring(keyPrefix.length());
                }
                double v = s.getMetricValue() == null ? 0.0 : s.getMetricValue();
                map.merge(k, v, Math::max);
            }
            return map;
        } catch (Exception e) {
            log.debug("读取指标窗口 {}/{} 失败: {}", type, keyPrefix, e.getMessage());
            return null;
        }
    }

    /**
     * 计算近 RATE_WINDOW_HOURS 小时内速率指标相对峰值的下降百分比。
     *
     * @return null 表示历史数据不足（少于 2 个采样点）
     */
    private Double rateDropPercent(String cluster, String type) {
        try {
            LocalDateTime end = LocalDateTime.now();
            LocalDateTime start = end.minusHours(RATE_WINDOW_HOURS);
            List<MetricsSnapshot> rows = metricsSnapshotRepository
                    .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(cluster, type, start, end);
            if (rows.size() < 2) return null;
            double peak = 0;
            for (MetricsSnapshot s : rows) {
                if (s.getMetricValue() != null) peak = Math.max(peak, s.getMetricValue());
            }
            if (peak <= 0) return 0.0;
            Double current = rows.get(rows.size() - 1).getMetricValue();
            double cur = current == null ? 0.0 : current;
            return Math.max(0.0, (peak - cur) * 100.0 / peak);
        } catch (Exception e) {
            log.debug("计算速率突降 {} 失败: {}", type, e.getMessage());
            return null;
        }
    }

    /**
     * 近 {@link #REBALANCE_WINDOW_HOURS} 小时出现重平衡的消费组数。
     *
     * <p>只查询「值 &gt; 0」的稀疏样本（rebalance_count 每 30 秒采样一次），
     * 避免把窗口内所有采样点拉进内存。
     *
     * @return null 表示查询失败
     */
    private Integer recentRebalanceGroups(String cluster) {
        try {
            LocalDateTime end = LocalDateTime.now();
            LocalDateTime start = end.minusHours(REBALANCE_WINDOW_HOURS);
            List<MetricsSnapshot> rows = metricsSnapshotRepository
                    .findByClusterNameAndMetricTypeAndMetricValueGreaterThanAndRecordedAtBetweenOrderByRecordedAtAsc(
                            cluster, "rebalance_count", 0.0, start, end);
            return (int) rows.stream()
                    .map(MetricsSnapshot::getMetricKey)
                    .filter(Objects::nonNull)
                    .distinct()
                    .count();
        } catch (Exception e) {
            log.debug("统计近 {} 小时重平衡消费组失败: {}", REBALANCE_WINDOW_HOURS, e.getMessage());
            return null;
        }
    }

    private static int intVal(Object o, int def) {
        if (o instanceof Number) return ((Number) o).intValue();
        return def;
    }

    private static long longVal(Object o) {
        if (o instanceof Number) return ((Number) o).longValue();
        if (o instanceof String) {
            try {
                return Long.parseLong(((String) o).trim());
            } catch (Exception ignore) {
                return 0L;
            }
        }
        return 0L;
    }

    private static String str(Object o) {
        return o == null ? null : String.valueOf(o);
    }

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
