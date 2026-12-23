package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.Code;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.DefaultItem;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** 巡检项目录唯一权威：29 条完整性、顺序、维度覆盖、defaultOf 与 describe 边界。 */
class InspectionCatalogTest {

    private static final List<String> EXPECTED_CODES = List.of(
            "CLUSTER_BROKER_ONLINE", "CLUSTER_CONTROLLER", "CLUSTER_ID",
            "CLUSTER_UNDER_REPLICATED", "CLUSTER_OFFLINE_PARTITION", "CLUSTER_ISR_RATIO",
            "CLUSTER_DISK_USAGE", "CLUSTER_ACTIVE_ALERTS", "CLUSTER_CONN_COUNT",
            "CLUSTER_REASSIGNMENT_ACTIVE",
            "TOPIC_SINGLE_REPLICA", "TOPIC_RF_LT_MIN_ISR", "TOPIC_INTERNAL_HEALTH",
            "TOPIC_NO_TRAFFIC", "TOPIC_PARTITION_BALANCE", "TOPIC_UNCLEAN_LEADER",
            "GROUP_TOTAL_LAG", "GROUP_TOP_LAG", "GROUP_REBALANCE_ACTIVE",
            "GROUP_NO_CONSUMER_LAG", "GROUP_CONSUME_SLOW", "GROUP_REBALANCE_RECENT",
            "PERF_REQUEST_LATENCY_AVG", "PERF_REQUEST_LATENCY_MAX", "PERF_NETWORK_IO",
            "PERF_PRODUCE_RATE", "PERF_CONSUME_RATE", "PERF_IO_WAIT", "PERF_CONN_RATE");

    @Test
    void defaultsContain29ItemsInExactOrder() {
        List<DefaultItem> defaults = InspectionCatalog.defaults();
        assertEquals(29, defaults.size());
        assertEquals(EXPECTED_CODES, defaults.stream().map(DefaultItem::code).collect(Collectors.toList()));
        assertEquals(EXPECTED_CODES, List.of(
                Code.CLUSTER_BROKER_ONLINE, Code.CLUSTER_CONTROLLER, Code.CLUSTER_ID,
                Code.CLUSTER_UNDER_REPLICATED, Code.CLUSTER_OFFLINE_PARTITION, Code.CLUSTER_ISR_RATIO,
                Code.CLUSTER_DISK_USAGE, Code.CLUSTER_ACTIVE_ALERTS, Code.CLUSTER_CONN_COUNT,
                Code.CLUSTER_REASSIGNMENT_ACTIVE,
                Code.TOPIC_SINGLE_REPLICA, Code.TOPIC_RF_LT_MIN_ISR, Code.TOPIC_INTERNAL_HEALTH,
                Code.TOPIC_NO_TRAFFIC, Code.TOPIC_PARTITION_BALANCE, Code.TOPIC_UNCLEAN_LEADER,
                Code.GROUP_TOTAL_LAG, Code.GROUP_TOP_LAG, Code.GROUP_REBALANCE_ACTIVE,
                Code.GROUP_NO_CONSUMER_LAG, Code.GROUP_CONSUME_SLOW, Code.GROUP_REBALANCE_RECENT,
                Code.PERF_REQUEST_LATENCY_AVG, Code.PERF_REQUEST_LATENCY_MAX, Code.PERF_NETWORK_IO,
                Code.PERF_PRODUCE_RATE, Code.PERF_CONSUME_RATE, Code.PERF_IO_WAIT, Code.PERF_CONN_RATE));
        assertThrows(UnsupportedOperationException.class, () -> defaults.add(defaults.get(0)));
    }

    @Test
    void defaultsCoverFourDimensionsWithCompleteMetadata() {
        List<DefaultItem> defaults = InspectionCatalog.defaults();
        assertEquals(29, defaults.stream().map(DefaultItem::code).distinct().count());
        assertEquals(10, countByCategory("CLUSTER"));
        assertEquals(6, countByCategory("TOPIC"));
        assertEquals(6, countByCategory("GROUP"));
        assertEquals(7, countByCategory("PERF"));

        Set<String> severities = Set.of("严重", "警告", "提示");
        for (DefaultItem d : defaults) {
            assertNotNull(d.code());
            assertNotNull(d.name());
            assertFalse(d.name().isBlank());
            assertNotNull(d.categoryName());
            assertFalse(d.categoryName().isBlank());
            assertEquals(InspectionScorer.dimName(d.category()), d.categoryName());
            assertTrue(severities.contains(d.severity()));
            assertNotNull(d.suggestion());
            assertFalse(d.suggestion().isBlank());
            assertNotNull(d.unit());
            assertNotNull(d.threshold());
        }
    }

    @Test
    void defaultOfFindsAllAndReturnsNullForUnknown() {
        for (DefaultItem d : InspectionCatalog.defaults()) {
            assertEquals(d, InspectionCatalog.defaultOf(d.code()));
        }
        assertNull(InspectionCatalog.defaultOf("UNKNOWN_CODE"));
        assertNull(InspectionCatalog.defaultOf(null));
    }

    @Test
    void describeMatchesThresholdTextAndBoundaries() {
        DefaultItem brokerOnline = InspectionCatalog.defaultOf(Code.CLUSTER_BROKER_ONLINE);
        assertEquals("≥100% 通过；≥80% 警告；否则失败", brokerOnline.describe(brokerOnline.unit()));
        assertEquals("状态由系统判定", InspectionCatalog.defaultOf(Code.CLUSTER_CONTROLLER).describe(""));
        assertEquals("≤0 个 通过；≤0 个 警告；否则失败",
                InspectionCatalog.defaultOf(Code.CLUSTER_OFFLINE_PARTITION)
                        .describe(InspectionCatalog.defaultOf(Code.CLUSTER_OFFLINE_PARTITION).unit()));

        assertEquals("≤1.5ms 通过；≤2.25ms 警告；否则仍为警告",
                InspectionCatalog.describe(InspectionThreshold.upper(1.5, 2.25, false), "ms"));
        assertEquals("≤0 通过；≤0 警告；否则失败",
                InspectionCatalog.describe(InspectionThreshold.upper(0, 0, true), null));
        assertEquals("-", InspectionCatalog.describe(null, "%"));
        assertEquals("-", InspectionCatalog.describe(new InspectionThreshold(null, null, null, true), "%"));
    }

    private static long countByCategory(String category) {
        return InspectionCatalog.defaults().stream().filter(d -> category.equals(d.category())).count();
    }
}
