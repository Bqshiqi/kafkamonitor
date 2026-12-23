package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;

import java.util.List;

/**
 * 巡检项目录：29 条默认元数据的唯一权威（纯 Java，无 Spring/DB 依赖）。
 *
 * <p>由 {@code InspectionConfigService} 作为数据库覆盖项的基准使用；编码保留 String 边界以兼容
 * DB / JSON，通过 {@link Code} 收口常量，不引入 enum。
 */
public final class InspectionCatalog {

    public static final String CAT_CLUSTER = "CLUSTER";
    public static final String CAT_TOPIC = "TOPIC";
    public static final String CAT_GROUP = "GROUP";
    public static final String CAT_PERF = "PERF";

    public static final String SEV_CRITICAL = "严重";
    public static final String SEV_WARN = "警告";
    public static final String SEV_INFO = "提示";

    private static final String UNIT_PCT = "%";
    private static final String UNIT_MS = "ms";
    private static final String UNIT_CNT = " 个";
    private static final String UNIT_MSG = " 条";
    private static final String UNIT_RATE = " 次/分";

    /** 29 个巡检项编码常量（String 边界，与 DEFAULTS 一一对应）。 */
    public static final class Code {
        public static final String CLUSTER_BROKER_ONLINE = "CLUSTER_BROKER_ONLINE";
        public static final String CLUSTER_CONTROLLER = "CLUSTER_CONTROLLER";
        public static final String CLUSTER_ID = "CLUSTER_ID";
        public static final String CLUSTER_UNDER_REPLICATED = "CLUSTER_UNDER_REPLICATED";
        public static final String CLUSTER_OFFLINE_PARTITION = "CLUSTER_OFFLINE_PARTITION";
        public static final String CLUSTER_ISR_RATIO = "CLUSTER_ISR_RATIO";
        public static final String CLUSTER_DISK_USAGE = "CLUSTER_DISK_USAGE";
        public static final String CLUSTER_ACTIVE_ALERTS = "CLUSTER_ACTIVE_ALERTS";
        public static final String CLUSTER_CONN_COUNT = "CLUSTER_CONN_COUNT";
        public static final String CLUSTER_REASSIGNMENT_ACTIVE = "CLUSTER_REASSIGNMENT_ACTIVE";
        public static final String TOPIC_SINGLE_REPLICA = "TOPIC_SINGLE_REPLICA";
        public static final String TOPIC_RF_LT_MIN_ISR = "TOPIC_RF_LT_MIN_ISR";
        public static final String TOPIC_INTERNAL_HEALTH = "TOPIC_INTERNAL_HEALTH";
        public static final String TOPIC_NO_TRAFFIC = "TOPIC_NO_TRAFFIC";
        public static final String TOPIC_PARTITION_BALANCE = "TOPIC_PARTITION_BALANCE";
        public static final String TOPIC_UNCLEAN_LEADER = "TOPIC_UNCLEAN_LEADER";
        public static final String GROUP_TOTAL_LAG = "GROUP_TOTAL_LAG";
        public static final String GROUP_TOP_LAG = "GROUP_TOP_LAG";
        public static final String GROUP_REBALANCE_ACTIVE = "GROUP_REBALANCE_ACTIVE";
        public static final String GROUP_NO_CONSUMER_LAG = "GROUP_NO_CONSUMER_LAG";
        public static final String GROUP_CONSUME_SLOW = "GROUP_CONSUME_SLOW";
        public static final String GROUP_REBALANCE_RECENT = "GROUP_REBALANCE_RECENT";
        public static final String PERF_REQUEST_LATENCY_AVG = "PERF_REQUEST_LATENCY_AVG";
        public static final String PERF_REQUEST_LATENCY_MAX = "PERF_REQUEST_LATENCY_MAX";
        public static final String PERF_NETWORK_IO = "PERF_NETWORK_IO";
        public static final String PERF_PRODUCE_RATE = "PERF_PRODUCE_RATE";
        public static final String PERF_CONSUME_RATE = "PERF_CONSUME_RATE";
        public static final String PERF_IO_WAIT = "PERF_IO_WAIT";
        public static final String PERF_CONN_RATE = "PERF_CONN_RATE";

        private Code() {}
    }

    /** 巡检项目录定义（8 字段，迁入自 InspectionConfigService.DefaultItem）。 */
    public record DefaultItem(String code, String name, String category, String categoryName,
                              String severity, String suggestion, String unit,
                              InspectionThreshold threshold) {

        /** 默认阈值的展示文案（与 InspectionConfigService.toView 原逻辑一致）。 */
        public String describe(String unit) {
            return InspectionCatalog.describe(threshold, unit);
        }
    }

    private static final List<DefaultItem> DEFAULTS = List.of(
            new DefaultItem(Code.CLUSTER_BROKER_ONLINE, "Broker 在线率", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "检查离线 Broker 的进程状态与网络连通性", UNIT_PCT,
                    InspectionThreshold.lower(100, 80, true)),
            new DefaultItem(Code.CLUSTER_CONTROLLER, "Active Controller", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "检查 Broker 状态与元数据服务（ZK / KRaft）", "",
                    InspectionThreshold.none()),
            new DefaultItem(Code.CLUSTER_ID, "集群 ID 一致性", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "检查 Broker 元数据一致性", "",
                    InspectionThreshold.none()),
            new DefaultItem(Code.CLUSTER_UNDER_REPLICATED, "副本不足分区数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "检查副本同步情况与 Broker 负载", UNIT_CNT,
                    InspectionThreshold.upper(0, 10, true)),
            new DefaultItem(Code.CLUSTER_OFFLINE_PARTITION, "离线分区数", CAT_CLUSTER, "集群与 Broker",
                    SEV_CRITICAL, "紧急处理：检查对应 Topic 的 Leader 与副本所在 Broker", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),
            new DefaultItem(Code.CLUSTER_ISR_RATIO, "ISR 比例", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "关注 ISR 收缩，排查慢副本与网络抖动", UNIT_PCT,
                    InspectionThreshold.lower(99, 95, true)),
            new DefaultItem(Code.CLUSTER_DISK_USAGE, "磁盘使用率", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "关注 Broker 磁盘容量，必要时清理或扩容", UNIT_PCT,
                    InspectionThreshold.upper(80, 90, true)),
            new DefaultItem(Code.CLUSTER_ACTIVE_ALERTS, "活跃告警事件数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "前往告警中心查看并处理", UNIT_MSG,
                    InspectionThreshold.upper(0, 3, true)),
            new DefaultItem(Code.CLUSTER_CONN_COUNT, "集群连接数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "排查异常客户端连接泄漏与客户端重复创建", UNIT_CNT,
                    InspectionThreshold.upper(1000, 3000, true)),
            new DefaultItem(Code.CLUSTER_REASSIGNMENT_ACTIVE, "重分配中的分区数", CAT_CLUSTER, "集群与 Broker",
                    SEV_WARN, "等待分区重分配完成，期间不要叠加新的迁移任务", UNIT_CNT,
                    InspectionThreshold.upper(0, 10, false)),

            new DefaultItem(Code.TOPIC_SINGLE_REPLICA, "单副本 Topic 数量", CAT_TOPIC, "Topic 与副本",
                    SEV_WARN, "建议将关键 Topic 副本因子调整为 ≥2", UNIT_CNT,
                    InspectionThreshold.upper(0, 5, true)),
            new DefaultItem(Code.TOPIC_RF_LT_MIN_ISR, "RF < min.insync.replicas 的 Topic", CAT_TOPIC, "Topic 与副本",
                    SEV_CRITICAL, "提高副本因子或下调 min.insync.replicas", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),
            new DefaultItem(Code.TOPIC_INTERNAL_HEALTH, "内部 Topic 健康", CAT_TOPIC, "Topic 与副本",
                    SEV_WARN, "内部 Topic 异常会影响消费位点，建议优先处理", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, false)),
            new DefaultItem(Code.TOPIC_NO_TRAFFIC, "无流量 Topic 数量", CAT_TOPIC, "Topic 与副本",
                    SEV_INFO, "确认是否为废弃 Topic，可考虑清理", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, false)),
            new DefaultItem(Code.TOPIC_PARTITION_BALANCE, "分区分布均衡性", CAT_TOPIC, "Topic 与副本",
                    SEV_INFO, "可通过分区重分配工具均衡 Leader 分布", UNIT_PCT,
                    InspectionThreshold.upper(20, 50, true)),
            new DefaultItem(Code.TOPIC_UNCLEAN_LEADER, "开启 unclean 选举的 Topic 数", CAT_TOPIC, "Topic 与副本",
                    SEV_CRITICAL, "关闭 unclean.leader.election.enable，避免 ISR 不足时选出落后副本导致静默丢消息", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),

            new DefaultItem(Code.GROUP_TOTAL_LAG, "消费组总积压量", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "关注积压趋势，必要时扩容消费者", UNIT_MSG,
                    InspectionThreshold.upper(0, 10000, true)),
            new DefaultItem(Code.GROUP_TOP_LAG, "单组最大积压量", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "检查该消费组的消费能力与业务处理耗时", UNIT_MSG,
                    InspectionThreshold.upper(1000, 10000, true)),
            new DefaultItem(Code.GROUP_REBALANCE_ACTIVE, "非 Stable 状态消费组数", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "排查是否存在频繁重平衡或消费者异常退出", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, false)),
            new DefaultItem(Code.GROUP_NO_CONSUMER_LAG, "无消费者但有积压的组数", CAT_GROUP, "消费组与积压",
                    SEV_CRITICAL, "确认消费者是否下线，必要时恢复消费者实例", UNIT_CNT,
                    InspectionThreshold.upper(0, 0, true)),
            new DefaultItem(Code.GROUP_CONSUME_SLOW, "消费速率是否落后于生产", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "关注消费滞后，必要时扩容消费者提升吞吐", UNIT_PCT,
                    InspectionThreshold.lower(50, 20, true)),
            new DefaultItem(Code.GROUP_REBALANCE_RECENT, "近 6 小时出现重平衡的消费组数", CAT_GROUP, "消费组与积压",
                    SEV_WARN, "排查消费者实例是否频繁启停、会话超时或长时间 GC 停顿", UNIT_CNT,
                    InspectionThreshold.upper(0, 3, false)),

            new DefaultItem(Code.PERF_REQUEST_LATENCY_AVG, "请求平均延迟", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "关注指标变化趋势，必要时排查集群负载", UNIT_MS,
                    InspectionThreshold.upper(50, 200, true)),
            new DefaultItem(Code.PERF_REQUEST_LATENCY_MAX, "请求最大延迟", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "关注指标变化趋势，必要时排查集群负载", UNIT_MS,
                    InspectionThreshold.upper(200, 1000, true)),
            new DefaultItem(Code.PERF_NETWORK_IO, "网络 IO 比例", CAT_PERF, "性能与稳定性",
                    SEV_INFO, "关注网络带宽使用情况", UNIT_PCT,
                    InspectionThreshold.upper(70, 90, true)),
            new DefaultItem(Code.PERF_PRODUCE_RATE, "生产速率突降", CAT_PERF, "性能与稳定性",
                    SEV_INFO, "确认上游生产端是否存在异常", UNIT_PCT,
                    InspectionThreshold.upper(30, 60, true)),
            new DefaultItem(Code.PERF_CONSUME_RATE, "消费速率突降", CAT_PERF, "性能与稳定性",
                    SEV_INFO, "确认下游消费端是否存在异常", UNIT_PCT,
                    InspectionThreshold.upper(30, 60, true)),
            new DefaultItem(Code.PERF_IO_WAIT, "IO 等待比例", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "关注磁盘 IO 瓶颈，排查大流量写入或磁盘老化", UNIT_PCT,
                    InspectionThreshold.upper(30, 60, true)),
            new DefaultItem(Code.PERF_CONN_RATE, "连接创建速率", CAT_PERF, "性能与稳定性",
                    SEV_WARN, "频繁建连多为客户端未复用连接，或 Broker 侧超时主动断开", UNIT_RATE,
                    InspectionThreshold.upper(50, 200, true))
    );

    private InspectionCatalog() {}

    /** 不可变、保序的默认目录。 */
    public static List<DefaultItem> defaults() {
        return DEFAULTS;
    }

    /** 按 code 查默认定义，未知返回 null。 */
    public static DefaultItem defaultOf(String code) {
        for (DefaultItem d : DEFAULTS) {
            if (d.code().equals(code)) return d;
        }
        return null;
    }

    /** 阈值描述文案（与 InspectionThreshold.describe 同源，供 DB 覆盖项与默认项共用）。 */
    public static String describe(InspectionThreshold threshold, String unit) {
        return threshold == null ? InspectionStatus.EMPTY_TEXT : threshold.describe(unit);
    }
}
