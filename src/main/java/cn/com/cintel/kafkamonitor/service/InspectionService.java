package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;
import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportSummary;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.entity.InspectionItem;
import cn.com.cintel.kafkamonitor.entity.InspectionReport;
import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.metrics.MetricsSnapshotStore;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionItemRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionReportRepository;
import cn.com.cintel.kafkamonitor.service.admin.ClusterReadPort;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCheckPlanner;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.Sample;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionObservation;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionScorer;
import cn.com.cintel.kafkamonitor.service.inspection.MetricWindowReducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.*;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.RATE_WINDOW_HOURS;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.REBALANCE_WINDOW_HOURS;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.TRAFFIC_WINDOW_MINUTES;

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
 * <p>本服务仅负责采集、组装 {@link InspectionObservation} 与落库；29 项推导由纯
 * {@link InspectionCheckPlanner} 完成，指标窗口归约由 {@link MetricWindowReducer} 完成。
 * 巡检项的启用开关、阈值、严重级别、处置建议来自 {@link InspectionConfigService}（页面可配），
 * 被禁用的巡检项不参与巡检与评分。
 */
@Service
public class InspectionService {

    private static final Logger log = LoggerFactory.getLogger(InspectionService.class);

    /** 巡检直接读取的集群级最新指标类型（均以 clusterKey() 为维度键） */
    private static final List<String> LATEST_METRIC_TYPES = List.of(
            DISK_USAGE, PERF_CONN_COUNT, CONSUMER_LAG_TOTAL, PRODUCE_RATE_TOTAL, CONSUME_RATE_TOTAL,
            PERF_LATENCY_AVG, PERF_LATENCY_MAX, PERF_IO_RATIO, PERF_IO_WAIT_RATIO, PERF_CONN_RATE);

    private static final DateTimeFormatter REPORT_NO_FMT = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");

    private final ClusterReadPort clusterReadPort;
    private final BrokerNodeRepository brokerNodeRepository;
    private final MetricsSnapshotStore metricsSnapshotStore;
    private final AlertEventRepository alertEventRepository;
    private final InspectionReportRepository inspectionReportRepository;
    private final InspectionItemRepository inspectionItemRepository;
    private final InspectionConfigService configService;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;

    @Autowired
    public InspectionService(ClusterReadPort clusterReadPort,
                             BrokerNodeRepository brokerNodeRepository,
                             MetricsSnapshotStore metricsSnapshotStore,
                             AlertEventRepository alertEventRepository,
                             InspectionReportRepository inspectionReportRepository,
                             InspectionItemRepository inspectionItemRepository,
                             InspectionConfigService configService,
                             PlatformTransactionManager transactionManager) {
        this(clusterReadPort, brokerNodeRepository, metricsSnapshotStore, alertEventRepository,
                inspectionReportRepository, inspectionItemRepository, configService,
                transactionManager, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock，使时间窗与评分报告时间可测。 */
    public InspectionService(ClusterReadPort clusterReadPort,
                             BrokerNodeRepository brokerNodeRepository,
                             MetricsSnapshotStore metricsSnapshotStore,
                             AlertEventRepository alertEventRepository,
                             InspectionReportRepository inspectionReportRepository,
                             InspectionItemRepository inspectionItemRepository,
                             InspectionConfigService configService,
                             PlatformTransactionManager transactionManager,
                             Clock clock) {
        this.clusterReadPort = clusterReadPort;
        this.brokerNodeRepository = brokerNodeRepository;
        this.metricsSnapshotStore = metricsSnapshotStore;
        this.alertEventRepository = alertEventRepository;
        this.inspectionReportRepository = inspectionReportRepository;
        this.inspectionItemRepository = inspectionItemRepository;
        this.configService = configService;
        // 报告与明细必须同一事务：避免「主表已提交、明细写失败」产生无明细的空报告
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.clock = clock;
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
        LocalDateTime start = LocalDateTime.now(clock);
        Map<String, InspectionItemConfigView> cfgs = configService.loadConfigs();
        InspectionObservation obs = collect(clusterName, cfgs);
        List<InspectionItemResult> items = InspectionCheckPlanner.plan(obs);

        LocalDateTime end = LocalDateTime.now(clock);
        InspectionReportResult result = buildReport(clusterName, triggerType, rangeType, start, end, items);
        persist(result, createdBy);
        return result;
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
                        .createdAt(LocalDateTime.now(clock))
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
                .dimensions(InspectionScorer.aggregateDimensions(items))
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
    // 数据采集（一次性拉取共享数据，组装纯核输入）
    // ==================================================================

    private InspectionObservation collect(String cluster, Map<String, InspectionItemConfigView> cfgs) {
        LocalDateTime now = LocalDateTime.now(clock);
        List<BrokerNode> nodes;
        try {
            nodes = brokerNodeRepository.findByClusterName(cluster);
        } catch (Exception e) {
            log.debug("巡检获取节点失败: {}", e.getMessage());
            nodes = Collections.emptyList();
        }
        // 六份集群实时取数收口到 port；降级已在 port 实现内完成
        ClusterInspectionSnapshot snapshot = clusterReadPort.read(cluster);
        int activeAlerts;
        try {
            activeAlerts = (int) alertEventRepository.countByClusterNameAndStatus(cluster, "FIRING");
        } catch (Exception e) {
            log.debug("巡检获取告警失败: {}", e.getMessage());
            activeAlerts = -1;
        }

        Map<String, Double> latest = new HashMap<>();
        for (String type : LATEST_METRIC_TYPES) {
            latest.put(type, metricsSnapshotStore.latestDoubleOrNull(cluster, type, clusterKey()));
        }
        List<Sample> topicRates = samples(metricsSnapshotStore.range(cluster, TOPIC_MSG_RATE, null,
                now.minusMinutes(TRAFFIC_WINDOW_MINUTES), now), true);
        List<Sample> rebalanceEvents = samples(metricsSnapshotStore.greaterThanRange(
                cluster, REBALANCE_COUNT, 0.0, now.minusHours(REBALANCE_WINDOW_HOURS), now), false);
        List<Sample> produceRates = samples(metricsSnapshotStore.range(cluster, PRODUCE_RATE_TOTAL, clusterKey(),
                now.minusHours(RATE_WINDOW_HOURS), now), false);
        List<Sample> consumeRates = samples(metricsSnapshotStore.range(cluster, CONSUME_RATE_TOTAL, clusterKey(),
                now.minusHours(RATE_WINDOW_HOURS), now), false);
        InspectionMetricWindow window = MetricWindowReducer.reduce(
                topicRates, rebalanceEvents, produceRates, consumeRates);

        List<String> brokerStatuses = nodes.stream().map(BrokerNode::getStatus).collect(Collectors.toList());
        return new InspectionObservation(cluster, brokerStatuses, snapshot, activeAlerts, latest, window, cfgs);
    }

    /** MetricsSnapshot → 纯核 Sample（topic 速率剥离 metricKey 前缀） */
    private static List<Sample> samples(List<MetricsSnapshot> rows, boolean stripTopicPrefix) {
        if (rows == null || rows.isEmpty()) return Collections.emptyList();
        List<Sample> out = new ArrayList<>(rows.size());
        for (MetricsSnapshot s : rows) {
            String key = s.getMetricKey();
            out.add(new Sample(stripTopicPrefix ? topicNameFromKey(key) : key, s.getMetricValue()));
        }
        return out;
    }

    // ==================================================================
    // 评分与报告组装
    // ==================================================================

    private InspectionReportResult buildReport(String cluster, String triggerType, String rangeType,
                                               LocalDateTime start, LocalDateTime end,
                                               List<InspectionItemResult> items) {
        InspectionScorer.ScoreResult sc = InspectionScorer.evaluate(items);

        return InspectionReportResult.builder()
                .reportNo("INS-" + start.format(REPORT_NO_FMT))
                .clusterName(cluster)
                .score(sc.score())
                .grade(InspectionScorer.gradeCode(sc.score()))
                .gradeName(InspectionScorer.gradeName(sc.score()))
                .totalItems(items.size())
                .passedCount(sc.passedCount())
                .warnCount(sc.warnCount())
                .failedCount(sc.failedCount())
                .collectFailedCount(sc.collectFailedCount())
                .triggerType(triggerType)
                .rangeType(rangeType)
                .startTime(start)
                .endTime(end)
                .durationMs(java.time.Duration.between(start, end).toMillis())
                .capped(sc.capped())
                .dimensions(sc.dimensions())
                .build();
    }
}
