package cn.com.cintel.kafkamonitor.metrics;

/**
 * 指标目录：metricType 常量的唯一权威来源，以及维度键（metricKey）的统一构造方式。
 *
 * <p>写入端与读取端都只引用此类，避免裸字符串在多处漂移。前缀格式保持原样：
 * 集群级 {@code cluster}、topic 级 {@code topic-}、group 级 {@code group-}、broker 级 {@code broker-}。
 */
public final class MetricsCatalog {

    private MetricsCatalog() {}

    // ---------- 维度键 ----------
    public static final String CLUSTER_KEY = "cluster";
    public static final String TOPIC_PREFIX = "topic-";
    public static final String GROUP_PREFIX = "group-";
    public static final String BROKER_PREFIX = "broker-";

    // ---------- 集群级指标 ----------
    public static final String ONLINE_COUNT = "online_count";
    public static final String CONSUMER_LAG_TOTAL = "consumer_lag_total";
    public static final String REBALANCE_ACTIVE = "rebalance_active";
    public static final String CONSUMER_GROUP_COUNT = "consumer_group_count";
    public static final String DISK_USAGE = "disk_usage";
    public static final String PERF_LATENCY_AVG = "perf_latency_avg";
    public static final String PERF_LATENCY_MAX = "perf_latency_max";
    public static final String PERF_IO_RATIO = "perf_io_ratio";
    public static final String PERF_IO_WAIT_RATIO = "perf_io_wait_ratio";
    public static final String PERF_CONN_COUNT = "perf_conn_count";
    public static final String PERF_CONN_RATE = "perf_conn_rate";
    public static final String PRODUCE_RATE_TOTAL = "produce_rate_total";
    public static final String CONSUME_RATE_TOTAL = "consume_rate_total";
    public static final String UNDER_REPLICATED_PARTITIONS = "under_replicated_partitions";
    public static final String OFFLINE_PARTITIONS = "offline_partitions";
    public static final String TOTAL_PARTITIONS = "total_partitions";
    public static final String ISR_RATIO = "isr_ratio";
    public static final String CONTROLLER_ID = "controller_id";
    public static final String TOTAL_REPLICAS = "total_replicas";
    public static final String IN_SYNC_REPLICAS = "in_sync_replicas";

    // ---------- Topic 级指标（key = topic-<name>）----------
    public static final String CONSUMER_LAG = "consumer_lag";
    public static final String TOPIC_MSG_RATE = "topic_msg_rate";

    // ---------- 消费组级指标（key = group-<groupId>）----------
    public static final String REBALANCE_COUNT = "rebalance_count";
    public static final String GROUP_MSG_RATE = "group_msg_rate";

    // ---------- Broker 级指标（key = broker-<id>）----------
    public static final String BROKER_ACTIVE = "broker_active";

    public static String clusterKey() {
        return CLUSTER_KEY;
    }

    public static String topicKey(String topicName) {
        return TOPIC_PREFIX + topicName;
    }

    public static String groupKey(String groupId) {
        return GROUP_PREFIX + groupId;
    }

    public static String brokerKey(long brokerId) {
        return BROKER_PREFIX + brokerId;
    }

    /** 从 topic 维度键剥离 {@code topic-} 前缀；非 topic 键原样返回，null 仍返回 null。 */
    public static String topicNameFromKey(String metricKey) {
        if (metricKey == null) return null;
        return metricKey.startsWith(TOPIC_PREFIX) ? metricKey.substring(TOPIC_PREFIX.length()) : metricKey;
    }
}
