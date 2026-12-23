package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.service.alert.AlertMetricCatalog.DataSource;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：8 个普通指标的 label/source/metricKey 与旧双 switch 一一对应。 */
class AlertMetricCatalogTest {

    @Test
    void eightMetricsMatchLegacyLabelSourceAndKey() {
        assertEquals(8, AlertMetricCatalog.values().length);

        assertMetric("CONSUMER_LAG_TOTAL", "消费者组总积压", DataSource.SNAPSHOT, "consumer_lag_total");
        assertMetric("UNDER_REPLICATED_PARTITIONS", "副本不足分区数", DataSource.SNAPSHOT, "under_replicated_partitions");
        assertMetric("OFFLINE_PARTITIONS", "离线分区数", DataSource.SNAPSHOT, "offline_partitions");
        assertMetric("REBALANCE_ACTIVE", "重平衡活跃", DataSource.SNAPSHOT, "rebalance_active");
        assertMetric("DISK_USAGE", "磁盘使用率(%)", DataSource.SNAPSHOT, "disk_usage");
        assertMetric("PERF_LATENCY_AVG", "平均请求延迟(ms)", DataSource.SNAPSHOT, "perf_latency_avg");
        assertMetric("BROKER_OFFLINE_COUNT", "离线Broker数", DataSource.BROKER, null);
        assertMetric("ONLINE_RATIO", "Broker在线率(%)", DataSource.BROKER, null);
    }

    private static void assertMetric(String type, String label, DataSource source, String metricKey) {
        AlertMetricCatalog metric = AlertMetricCatalog.from(type);
        assertNotNull(metric, type);
        assertEquals(type, metric.name());
        assertEquals(label, metric.label());
        assertEquals(source, metric.source());
        assertEquals(metricKey, metric.metricKey());
        assertEquals(label, AlertMetricCatalog.label(type));
        assertEquals(source, AlertMetricCatalog.source(type));
        assertEquals(metricKey, AlertMetricCatalog.metricKey(type));
    }

    @Test
    void unknownAndNullMetricTypeFallbackToLegacyDefaults() {
        assertEquals("UNKNOWN_METRIC", AlertMetricCatalog.label("UNKNOWN_METRIC"));
        assertNull(AlertMetricCatalog.source("UNKNOWN_METRIC"));
        assertNull(AlertMetricCatalog.metricKey("UNKNOWN_METRIC"));
        assertNull(AlertMetricCatalog.from("UNKNOWN_METRIC"));

        assertNull(AlertMetricCatalog.label(null));
        assertNull(AlertMetricCatalog.source(null));
        assertNull(AlertMetricCatalog.metricKey(null));
        assertNull(AlertMetricCatalog.from(null));
    }

    @Test
    void consumptionDropAndLowercaseSnapshotKeysAreNotInCatalog() {
        // CONSUMPTION_DROP 由 resolveDropTargets 分派，不在 catalog
        assertNull(AlertMetricCatalog.from("CONSUMPTION_DROP"));
        assertNull(AlertMetricCatalog.source("CONSUMPTION_DROP"));
        assertNull(AlertMetricCatalog.metricKey("CONSUMPTION_DROP"));
        assertEquals("CONSUMPTION_DROP", AlertMetricCatalog.label("CONSUMPTION_DROP"));

        // metrics/MetricsCatalog 的小写快照命名空间与告警大写 metricType 不同，不复用
        assertNull(AlertMetricCatalog.from("consumer_lag_total"));
        assertNull(AlertMetricCatalog.source("consumer_lag_total"));
    }
}
