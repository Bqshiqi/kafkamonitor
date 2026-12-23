package cn.com.cintel.kafkamonitor.service.alert;

/**
 * 告警指标目录：大写 {@code metricType} 的纯元数据（展示文案、取数数据源、快照 key）。
 *
 * <p>只合并原 {@code AlertEngineService.resolveValue} 与 {@code metricLabel} 的 8 个普通指标 case；
 * {@code CONSUMPTION_DROP} 由 {@code resolveDropTargets} 按 DeclineHit 分派，不在此目录。
 * 与 {@code metrics/MetricsCatalog} 的小写快照指标常量属不同命名空间，不复用其目录，
 * 仅在本枚举内以字面量记录快照读取所需的 key（见 ADR 0031）。
 * 纯元数据，无 IO / Spring 依赖。
 */
public enum AlertMetricCatalog {

    CONSUMER_LAG_TOTAL("消费者组总积压", DataSource.SNAPSHOT, "consumer_lag_total"),
    UNDER_REPLICATED_PARTITIONS("副本不足分区数", DataSource.SNAPSHOT, "under_replicated_partitions"),
    OFFLINE_PARTITIONS("离线分区数", DataSource.SNAPSHOT, "offline_partitions"),
    REBALANCE_ACTIVE("重平衡活跃", DataSource.SNAPSHOT, "rebalance_active"),
    DISK_USAGE("磁盘使用率(%)", DataSource.SNAPSHOT, "disk_usage"),
    PERF_LATENCY_AVG("平均请求延迟(ms)", DataSource.SNAPSHOT, "perf_latency_avg"),
    BROKER_OFFLINE_COUNT("离线Broker数", DataSource.BROKER, null),
    ONLINE_RATIO("Broker在线率(%)", DataSource.BROKER, null);

    /** 告警取数数据源：快照仓储或 Broker 节点仓储。 */
    public enum DataSource { SNAPSHOT, BROKER }

    private final String label;
    private final DataSource source;
    private final String metricKey;

    AlertMetricCatalog(String label, DataSource source, String metricKey) {
        this.label = label;
        this.source = source;
        this.metricKey = metricKey;
    }

    public String label() {
        return label;
    }

    public DataSource source() {
        return source;
    }

    /** 快照类指标的读取 key；BROKER 类指标无快照 key，返回 null。 */
    public String metricKey() {
        return metricKey;
    }

    /** 按大写 metricType 精确匹配；未知或 null 返回 null。 */
    public static AlertMetricCatalog from(String metricType) {
        if (metricType == null) return null;
        for (AlertMetricCatalog metric : values()) {
            if (metric.name().equals(metricType)) return metric;
        }
        return null;
    }

    /** 展示文案；未知类型原样返回 type（与原 metricLabel 的 default 一致）。 */
    public static String label(String metricType) {
        AlertMetricCatalog metric = from(metricType);
        return metric == null ? metricType : metric.label;
    }

    /** 取数数据源；未知类型返回 null（与原 resolveValue 的 default 一致）。 */
    public static DataSource source(String metricType) {
        AlertMetricCatalog metric = from(metricType);
        return metric == null ? null : metric.source;
    }

    /** 快照读取 key；未知或 BROKER 类指标返回 null。 */
    public static String metricKey(String metricType) {
        AlertMetricCatalog metric = from(metricType);
        return metric == null ? null : metric.metricKey;
    }
}
