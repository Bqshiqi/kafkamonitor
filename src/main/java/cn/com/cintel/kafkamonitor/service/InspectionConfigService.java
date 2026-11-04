package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import cn.com.cintel.kafkamonitor.entity.InspectionItemConfig;
import cn.com.cintel.kafkamonitor.entity.InspectionSetting;
import cn.com.cintel.kafkamonitor.repository.InspectionItemConfigRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionSettingRepository;
import com.google.gson.Gson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 巡检配置服务：巡检项阈值配置 + 定时巡检设置。
 *
 * <p>巡检项目录以内置定义为基准（编码/名称/维度/单位/默认阈值），数据库
 * {@code inspection_item_config} 中的记录作为覆盖项；即使库中无记录也能正常巡检。
 * 权重为系统固定值，接口不接受修改。
 */
@Service
public class InspectionConfigService {

    private static final Logger log = LoggerFactory.getLogger(InspectionConfigService.class);

    public static final String KEY_SCHEDULE_ENABLED = "schedule.enabled";
    public static final String KEY_SCHEDULE_CRON = "schedule.cron";
    public static final String DEFAULT_CRON = "0 0 8 * * ?";

    private static final String CAT_CLUSTER = "CLUSTER";
    private static final String CAT_TOPIC = "TOPIC";
    private static final String CAT_GROUP = "GROUP";
    private static final String CAT_PERF = "PERF";

    private static final String SEV_CRITICAL = "严重";
    private static final String SEV_WARN = "警告";
    private static final String SEV_INFO = "提示";

    private static final String UNIT_PCT = "%";
    private static final String UNIT_MS = "ms";
    private static final String UNIT_CNT = " 个";
    private static final String UNIT_MSG = " 条";
    private static final String UNIT_RATE = " 次/分";

    /** 巡检项目录定义 */
    private record DefaultItem(String code, String name, String category, String categoryName,
                               String severity, String suggestion, String unit,
                               InspectionThreshold threshold) {}

    private static final List<DefaultItem> DEFAULTS = List.of(
            new DefaultItem("CLUSTER_BROKER_ONLINE", "Broker 在线率", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "检查离线 Broker 的进程状态与网络连通性", UNIT_PCT,
                    InspectionThreshold.lower(100, 80, true)),
            new DefaultItem("CLUSTER_CONTROLLER", "Active Controller", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "检查 Broker 状态与元数据服务（ZK / KRaft）", "",
                    InspectionThreshold.none()),
            new DefaultItem("CLUSTER_ID", "集群 ID 一致性", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "检查 Broker 元数据一致性", "",
                    InspectionThreshold.none()),
            new DefaultItem("CLUSTER_UNDER_REPLICATED", "副本不足分区数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "检查副本同步情况与 Broker 负载", UNIT_CNT,
                    InspectionThreshold.upper(0, 10, true)),
            new DefaultItem("CLUSTER_OFFLINE_PARTITION", "离线分区数", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "紧急处理：检查对应 Topic 的 Leader 与副本所在 Broker", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),
            new DefaultItem("CLUSTER_ISR_RATIO", "ISR 比例", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "关注 ISR 收缩，排查慢副本与网络抖动", UNIT_PCT,
                    InspectionThreshold.lower(99, 95, true)),
            new DefaultItem("CLUSTER_DISK_USAGE", "磁盘使用率", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "关注 Broker 磁盘容量，必要时清理或扩容", UNIT_PCT,
                    InspectionThreshold.upper(80, 90, true)),
            new DefaultItem("CLUSTER_ACTIVE_ALERTS", "活跃告警事件数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "前往告警中心查看并处理", UNIT_MSG,
                    InspectionThreshold.upper(0, 3, true)),
            new DefaultItem("CLUSTER_CONN_COUNT", "集群连接数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "排查异常客户端连接泄漏与客户端重复创建", UNIT_CNT,
                    InspectionThreshold.upper(1000, 3000, true)),
            new DefaultItem("CLUSTER_REASSIGNMENT_ACTIVE", "重分配中的分区数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "等待分区重分配完成，期间不要叠加新的迁移任务", UNIT_CNT,
                    InspectionThreshold.upper(0, 10, false)),

            new DefaultItem("TOPIC_SINGLE_REPLICA", "单副本 Topic 数量", CAT_TOPIC, "Topic 与副本",
                    SEV_WARN, "建议将关键 Topic 副本因子调整为 ≥2", UNIT_CNT,
                    InspectionThreshold.upper(0, 5, true)),
            new DefaultItem("TOPIC_RF_LT_MIN_ISR", "RF < min.insync.replicas 的 Topic", CAT_TOPIC, "Topic 与副本",
                    SEV_CRITICAL, "提高副本因子或下调 min.insync.replicas", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),
            new DefaultItem("TOPIC_INTERNAL_HEALTH", "内部 Topic 健康", CAT_TOPIC, "Topic 与副本",
                    SEV_WARN, "内部 Topic 异常会影响消费位点，建议优先处理", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, false)),
            new DefaultItem("TOPIC_NO_TRAFFIC", "无流量 Topic 数量", CAT_TOPIC, "Topic 与副本",
                    SEV_INFO, "确认是否为废弃 Topic，可考虑清理", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, false)),
            new DefaultItem("TOPIC_PARTITION_BALANCE", "分区分布均衡性", CAT_TOPIC, "Topic 与副本",
                    SEV_INFO, "可通过分区重分配工具均衡 Leader 分布", UNIT_PCT,
                    InspectionThreshold.upper(20, 50, true)),
            new DefaultItem("TOPIC_UNCLEAN_LEADER", "开启 unclean 选举的 Topic 数", CAT_TOPIC, "Topic 与副本",
                    SEV_CRITICAL, "关闭 unclean.leader.election.enable，避免 ISR 不足时选出落后副本导致静默丢消息", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),

            new DefaultItem("GROUP_TOTAL_LAG", "消费组总积压量", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "关注积压趋势，必要时扩容消费者", UNIT_MSG,
                    InspectionThreshold.upper(0, 10000, true)),
            new DefaultItem("GROUP_TOP_LAG", "单组最大积压量", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "检查该消费组的消费能力与业务处理耗时", UNIT_MSG,
                    InspectionThreshold.upper(1000, 10000, true)),
            new DefaultItem("GROUP_REBALANCE_ACTIVE", "非 Stable 状态消费组数", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "排查是否存在频繁重平衡或消费者异常退出", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, false)),
            new DefaultItem("GROUP_NO_CONSUMER_LAG", "无消费者但有积压的组数", CAT_GROUP, "消费组与积压",
                    SEV_CRITICAL, "确认消费者是否下线，必要时恢复消费者实例", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),
            new DefaultItem("GROUP_CONSUME_SLOW", "消费速率是否落后于生产", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "关注消费滞后，必要时扩容消费者提升吞吐", UNIT_PCT,
                    InspectionThreshold.lower(50, 20, true)),
            new DefaultItem("GROUP_REBALANCE_RECENT", "近 6 小时出现重平衡的消费组数", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "排查消费者实例是否频繁启停、会话超时或长时间 GC 停顿", UNIT_CNT,
                    InspectionThreshold.upper(0, 3, false)),

            new DefaultItem("PERF_REQUEST_LATENCY_AVG", "请求平均延迟", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "关注指标变化趋势，必要时排查集群负载", UNIT_MS,
                    InspectionThreshold.upper(50, 200, true)),
            new DefaultItem("PERF_REQUEST_LATENCY_MAX", "请求最大延迟", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "关注指标变化趋势，必要时排查集群负载", UNIT_MS,
                    InspectionThreshold.upper(200, 1000, true)),
            new DefaultItem("PERF_NETWORK_IO", "网络 IO 比例", CAT_PERF, "性能与稳定性",
                    SEV_INFO, "关注网络带宽使用情况", UNIT_PCT,
                    InspectionThreshold.upper(70, 90, true)),
            new DefaultItem("PERF_PRODUCE_RATE", "生产速率突降", CAT_PERF, "性能与稳定性",
                    SEV_INFO, "确认上游生产端是否存在异常", UNIT_PCT,
                    InspectionThreshold.upper(30, 60, true)),
            new DefaultItem("PERF_CONSUME_RATE", "消费速率突降", CAT_PERF, "性能与稳定性",
                    SEV_INFO, "确认下游消费端是否存在异常", UNIT_PCT,
                    InspectionThreshold.upper(30, 60, true)),
            new DefaultItem("PERF_IO_WAIT", "IO 等待比例", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "关注磁盘 IO 瓶颈，排查大流量写入或磁盘老化", UNIT_PCT,
                    InspectionThreshold.upper(30, 60, true)),
            new DefaultItem("PERF_CONN_RATE", "连接创建速率", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "频繁建连多为客户端未复用连接，或 Broker 侧超时主动断开", UNIT_RATE,
                    InspectionThreshold.upper(50, 200, true))
    );

    private final InspectionItemConfigRepository configRepository;
    private final InspectionSettingRepository settingRepository;
    private final Gson gson = new Gson();

    public InspectionConfigService(InspectionItemConfigRepository configRepository,
                                   InspectionSettingRepository settingRepository) {
        this.configRepository = configRepository;
        this.settingRepository = settingRepository;
    }

    // ==================================================================
    // 巡检项配置
    // ==================================================================

    /** 全部巡检项配置（库中覆盖项 + 内置默认），按目录顺序 */
    public List<InspectionItemConfigView> listConfigs() {
        Map<String, InspectionItemConfig> db = new LinkedHashMap<>();
        try {
            for (InspectionItemConfig e : configRepository.findAll()) {
                if (e.getItemCode() != null) db.put(e.getItemCode(), e);
            }
        } catch (Exception e) {
            log.warn("读取巡检项配置失败，使用内置默认: {}", e.getMessage());
        }
        List<InspectionItemConfigView> out = new ArrayList<>();
        for (DefaultItem d : DEFAULTS) {
            out.add(toView(d, db.get(d.code())));
        }
        return out;
    }

    /** 供巡检执行使用的配置表（itemCode -> 配置） */
    public Map<String, InspectionItemConfigView> loadConfigs() {
        return listConfigs().stream()
                .collect(Collectors.toMap(InspectionItemConfigView::getItemCode, v -> v, (a, b) -> a, LinkedHashMap::new));
    }

    /** 批量更新巡检项配置（仅阈值/启用/严重级别/建议可改，权重固定） */
    @Transactional
    public int updateConfigs(List<InspectionItemConfigView> updates, String updatedBy) {
        if (updates == null || updates.isEmpty()) return 0;
        int count = 0;
        for (InspectionItemConfigView u : updates) {
            if (u == null || u.getItemCode() == null) continue;
            DefaultItem def = defaultOf(u.getItemCode());
            if (def == null) continue; // 仅允许配置已知巡检项
            try {
                InspectionItemConfig entity = configRepository.findByItemCode(def.code())
                        .orElseGet(() -> InspectionItemConfig.builder()
                                .itemCode(def.code())
                                .itemName(def.name())
                                .category(def.category())
                                .categoryName(def.categoryName())
                                .weight(BigDecimal.ONE)
                                .build());
                if (u.getEnabled() != null) {
                    entity.setEnabled(u.getEnabled());
                }
                if (u.getSeverity() != null && !u.getSeverity().isBlank()) {
                    entity.setSeverity(u.getSeverity().trim());
                }
                if (u.getSuggestion() != null) {
                    entity.setSuggestion(truncate(u.getSuggestion().trim(), 500));
                }
                if (u.getThreshold() != null) {
                    String json = toJson(u.getThreshold());
                    if (json != null) entity.setThresholdConfig(json);
                }
                entity.setUpdatedBy(updatedBy);
                entity.setUpdatedAt(LocalDateTime.now());
                configRepository.save(entity);
                count++;
            } catch (Exception e) {
                log.warn("更新巡检项配置失败 {}: {}", def.code(), e.getMessage());
            }
        }
        return count;
    }

    private InspectionItemConfigView toView(DefaultItem d, InspectionItemConfig e) {
        boolean enabled = true;
        String severity = d.severity();
        String suggestion = d.suggestion();
        String json = null;
        Long id = null;
        BigDecimal weight = BigDecimal.ONE;
        String updatedBy = null;
        LocalDateTime updatedAt = null;

        if (e != null) {
            id = e.getId();
            enabled = e.getEnabled() == null || e.getEnabled();
            if (e.getSeverity() != null && !e.getSeverity().isBlank()) severity = e.getSeverity();
            if (e.getSuggestion() != null) suggestion = e.getSuggestion();
            if (e.getWeight() != null) weight = e.getWeight();
            json = e.getThresholdConfig();
            updatedBy = e.getUpdatedBy();
            updatedAt = e.getUpdatedAt();
        }
        InspectionThreshold threshold = (json == null || json.isBlank())
                ? d.threshold() : parseThreshold(json, d.code());
        return InspectionItemConfigView.builder()
                .id(id)
                .itemCode(d.code())
                .itemName(d.name())
                .category(d.category())
                .categoryName(d.categoryName())
                .enabled(enabled)
                .severity(severity)
                .weight(weight)
                .threshold(threshold)
                .thresholdText(threshold.describe(d.unit()))
                .unit(d.unit())
                .suggestion(suggestion)
                .updatedBy(updatedBy)
                .updatedAt(updatedAt)
                .build();
    }

    /** 解析阈值 JSON，失败时回退为「系统判定」以避免误判 */
    public InspectionThreshold parseThreshold(String json, String itemCode) {
        try {
            InspectionThreshold t = gson.fromJson(json, InspectionThreshold.class);
            if (t == null) return InspectionThreshold.none();
            String dir = t.getDir();
            if (!InspectionThreshold.DIR_UPPER.equals(dir)
                    && !InspectionThreshold.DIR_LOWER.equals(dir)
                    && !InspectionThreshold.DIR_NONE.equals(dir)) {
                t.setDir(InspectionThreshold.DIR_UPPER);
            }
            return t;
        } catch (Exception e) {
            log.warn("巡检项 {} 阈值配置解析失败，回退为系统判定: {}", itemCode, e.getMessage());
            return InspectionThreshold.none();
        }
    }

    /** 序列化阈值；失败返回 null（调用方跳过更新） */
    public String toJson(InspectionThreshold threshold) {
        try {
            return gson.toJson(threshold);
        } catch (Exception e) {
            log.warn("阈值配置序列化失败: {}", e.getMessage());
            return null;
        }
    }

    public String unitOf(String itemCode) {
        DefaultItem d = defaultOf(itemCode);
        return d == null ? "" : d.unit();
    }

    private static DefaultItem defaultOf(String itemCode) {
        for (DefaultItem d : DEFAULTS) {
            if (d.code().equals(itemCode)) return d;
        }
        return null;
    }

    // ==================================================================
    // 定时巡检设置
    // ==================================================================

    public boolean isScheduleEnabled() {
        try {
            return settingRepository.findById(KEY_SCHEDULE_ENABLED)
                    .map(s -> "true".equalsIgnoreCase(s.getSettingValue()))
                    .orElse(false);
        } catch (Exception e) {
            log.warn("读取定时巡检开关失败: {}", e.getMessage());
            return false;
        }
    }

    public String getScheduleCron() {
        try {
            return settingRepository.findById(KEY_SCHEDULE_CRON)
                    .map(InspectionSetting::getSettingValue)
                    .filter(v -> v != null && !v.isBlank())
                    .orElse(DEFAULT_CRON);
        } catch (Exception e) {
            log.warn("读取定时巡检 cron 失败: {}", e.getMessage());
            return DEFAULT_CRON;
        }
    }

    @Transactional
    public void updateSchedule(Boolean enabled, String cron, String updatedBy) {
        if (enabled != null) {
            saveSetting(KEY_SCHEDULE_ENABLED, String.valueOf(enabled), updatedBy);
        }
        if (cron != null && !cron.isBlank()) {
            saveSetting(KEY_SCHEDULE_CRON, cron.trim(), updatedBy);
        }
    }

    private void saveSetting(String key, String value, String updatedBy) {
        InspectionSetting setting = settingRepository.findById(key)
                .orElseGet(() -> InspectionSetting.builder().settingKey(key).build());
        setting.setSettingValue(value);
        setting.setUpdatedBy(updatedBy);
        setting.setUpdatedAt(LocalDateTime.now());
        settingRepository.save(setting);
    }

    /** 校验 cron 表达式（Spring 6 位格式：秒 分 时 日 月 周） */
    public static boolean isValidCron(String cron) {
        return cron != null && !cron.isBlank() && CronExpression.isValidExpression(cron.trim());
    }

    private static String truncate(String s, int max) {
        if (s == null) return null;
        return s.length() <= max ? s : s.substring(0, max);
    }
}
