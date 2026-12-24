package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.InspectionReport;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.repository.InspectionItemRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionReportRepository;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.service.inspection.CronState;
import cn.com.cintel.kafkamonitor.service.inspection.CronTriggerGate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 定时巡检与报告保留期清理。
 *
 * <p>定时巡检默认关闭，开关与 cron 存于 {@code inspection_setting}，可在页面直接编辑。
 * 由于 Spring 的 {@code @Scheduled(cron)} 无法在运行期变更，这里采用「轮询 + cron 边界匹配」：
 * 每 30 秒检查一次，若 cron 的下一次触发时间已到达则执行巡检。
 */
@Service
@EnableScheduling
public class InspectionScheduleService {

    private static final Logger log = LoggerFactory.getLogger(InspectionScheduleService.class);

    /** 轮询间隔（秒），需小于 cron 的最小粒度（1 分钟） */
    private static final int POLL_SECONDS = 30;

    private final InspectionConfigService configService;
    private final InspectionService inspectionService;
    private final KafkaClusterRepository clusterRepository;
    private final InspectionReportRepository reportRepository;
    private final InspectionItemRepository itemRepository;
    private final Clock clock;
    private final CronTriggerGate gate = new CronTriggerGate();

    /** 报告保留天数 */
    @Value("${inspection.retention-days:30}")
    private int retentionDays;

    /** cron 触发游标（最近一次已处理触发点 + 上次使用的 cron，由 gate 纯决策产出） */
    private volatile CronState state = CronState.empty();
    /** 单飞标记：避免同一时刻重复进入巡检（慢巡检 + 多实例/线程池扩容时的兜底） */
    private final AtomicBoolean running = new AtomicBoolean(false);

    @Autowired
    public InspectionScheduleService(InspectionConfigService configService,
                                     InspectionService inspectionService,
                                     KafkaClusterRepository clusterRepository,
                                     InspectionReportRepository reportRepository,
                                     InspectionItemRepository itemRepository) {
        this(configService, inspectionService, clusterRepository, reportRepository, itemRepository,
                Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock，使 cron 边界判定可测。 */
    public InspectionScheduleService(InspectionConfigService configService,
                                     InspectionService inspectionService,
                                     KafkaClusterRepository clusterRepository,
                                     InspectionReportRepository reportRepository,
                                     InspectionItemRepository itemRepository,
                                     Clock clock) {
        this.configService = configService;
        this.inspectionService = inspectionService;
        this.clusterRepository = clusterRepository;
        this.reportRepository = reportRepository;
        this.itemRepository = itemRepository;
        this.clock = clock;
    }

    // ==================================================================
    // 定时巡检
    // ==================================================================

    @Scheduled(fixedDelay = POLL_SECONDS * 1000L, initialDelay = 30_000L)
    public void tick() {
        try {
            if (!configService.isScheduleEnabled()) {
                state = CronState.empty();
                return;
            }
            String cron = configService.getScheduleCron();
            if (!InspectionConfigService.isValidCron(cron)) {
                log.warn("定时巡检 cron 表达式无效，跳过: {}", cron);
                return;
            }
            LocalDateTime now = LocalDateTime.now(clock).withSecond(0).withNano(0);

            CronTriggerGate.Decision decision = gate.decide(state, cron, now, POLL_SECONDS);
            state = decision.nextState();
            if (decision.shouldTrigger()) {
                if (!running.compareAndSet(false, true)) {
                    log.debug("上一轮定时巡检尚未结束，跳过本次触发");
                    return;
                }
                try {
                    runScheduledInspection();
                } finally {
                    running.set(false);
                }
            }
        } catch (Exception e) {
            log.warn("定时巡检调度异常: {}", e.getMessage());
        }
    }

    /** 对全部启用集群执行巡检并归档 */
    private void runScheduledInspection() {
        List<KafkaCluster> clusters;
        try {
            clusters = clusterRepository.findByEnabledTrue();
        } catch (Exception e) {
            log.warn("定时巡检读取集群失败: {}", e.getMessage());
            return;
        }
        for (KafkaCluster cluster : clusters) {
            try {
                inspectionService.runInspection(cluster.getClusterName(), "SCHEDULE", "REALTIME", "SYSTEM");
                log.info("定时巡检完成: {}", cluster.getClusterName());
            } catch (Exception e) {
                log.warn("定时巡检失败 {}: {}", cluster.getClusterName(), e.getMessage());
            }
        }
    }

    // ==================================================================
    // 报告保留期清理（默认保留 30 天）
    // ==================================================================

    @Scheduled(cron = "0 30 3 * * ?")
    @Transactional
    public void cleanupExpiredReports() {
        int days = RetentionCutoff.normalizeDays(retentionDays);
        try {
            LocalDateTime before = RetentionCutoff.dayStartCutoff(clock, days);
            List<InspectionReport> expired = reportRepository.findByCreatedAtBefore(before);
            if (expired.isEmpty()) return;
            List<Long> ids = expired.stream().map(InspectionReport::getId).toList();
            itemRepository.deleteByReportIdIn(ids);
            reportRepository.deleteAllById(ids);
            log.info("巡检报告清理完成，删除 {} 条（保留 {} 天）", ids.size(), days);
        } catch (Exception e) {
            log.warn("巡检报告清理失败: {}", e.getMessage());
        }
    }

    /** 保留天数（供接口展示） */
    public int getRetentionDays() {
        return RetentionCutoff.normalizeDays(retentionDays);
    }
}
